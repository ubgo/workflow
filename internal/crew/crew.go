// Package crew has the workers that play a life of package lives: one at a time, over any backend. Somebody else
// acts around each call that they make of it, and they die or are replaced in the middle of anything.
package crew

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
)

// Store is a backend with what the lives need of it.
type Store interface {
	backend.Backend
	backend.BulkMover
	backend.FlowVersioner
	backend.Limiter
	backend.Lister
	backend.Mover
	backend.NeedLister
	backend.NodeKeeper
	backend.Pauser
	backend.Pruner
	backend.Querier
	backend.Scheduler
	backend.Viewer
}

// Crew is one worker at a time on one backend.
type Crew struct {
	t     testing.TB
	db    Store
	eng   *engine.Engine // the operator's and the customer's
	grace time.Duration
	lease time.Duration
	at    func(lives.InsidePoint)
	defs  []workflow.Definition
	hangs bool

	mu   sync.Mutex     // guards now and hung
	now  *workerStore   // the backend of the worker that lives
	hung []*workerStore // those whose calls hung, and may be at work again
	all  sync.WaitGroup
	held holders
	most int          // see MostLost
	late atomic.Int64 // the calls that came to the store after their worker had given up on them
}

// New makes a crew with nobody at work yet, whose workers have these times.
func New(t testing.TB, db Store, grace, lease time.Duration) *Crew {
	return &Crew{t: t, db: db, eng: engine.New(db, engine.StartOnly(), engine.Logger(nil)), grace: grace, lease: lease}
}

// Hangs lets a life have the calls of a worker hang for longer than its lease, while another one works. It needs a
// real clock: a pass saves under its lock, and no time passes in a bubble while another goroutine waits for that.
func (c *Crew) Hangs() { c.hangs = true }

// canHang is what a life calls for that, nil when it may not.
func (c *Crew) canHang() func() time.Duration {
	if !c.hangs {
		return nil
	}
	return c.hang
}

// Late is how many calls came to the store after their worker had given up on them.
func (c *Crew) Late() int64 { return c.late.Load() }

// StoryRefused is that a store refused a worker that had lost its run.
const StoryRefused = "a write was refused, since another worker had the run"

// Refused is how many writes of a worker were refused since another one had taken the run.
func (c *Crew) Refused() int64 { return c.held.refused.Load() }

// holders knows each lease of each run, as the claims gave them, and holds the store to them: no write under an older
// one is taken, and nobody gets a run while another worker has it. It asks nobody else, so a store that forgets to look
// at the lease is named.
type holders struct {
	mu      sync.Mutex // guards what follows but refused
	newest  map[workflow.RunID]int64
	leases  map[workflow.RunID]map[int64]*leaseKnown // by token
	counted map[workflow.RunID]lostCall              // the call for which the store counted the most
	refused atomic.Int64
}

// leaseKnown is a lease as its worker knows it.
type leaseKnown struct {
	took    time.Time // the claim had given it
	until   time.Time // it is not over before this
	isEnded bool      // its worker ended the pass itself, or was not let in
}

// lostCall is how many workers the store says that a call lost.
type lostCall struct {
	key string
	n   int
}

// took notes a lease for so long that a claim gave, which was asked for at that time.
func (h *holders) took(run workflow.RunID, l journal.Lease, asked time.Time, long time.Duration) {
	n, err := strconv.ParseInt(l.Token, 10, 64)
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.newest == nil {
		h.newest, h.leases, h.counted = map[workflow.RunID]int64{}, map[workflow.RunID]map[int64]*leaseKnown{}, map[workflow.RunID]lostCall{}
	}
	h.newest[run] = max(h.newest[run], n)
	if h.leases[run] == nil {
		h.leases[run] = map[int64]*leaseKnown{}
	}
	h.leases[run][n] = &leaseKnown{took: time.Now(), until: asked.Add(long)}
}

// with changes what is known of a lease.
func (h *holders) with(run workflow.RunID, l journal.Lease, change func(*leaseKnown)) {
	n, _ := strconv.ParseInt(l.Token, 10, 64)
	h.mu.Lock()
	defer h.mu.Unlock()
	if known := h.leases[run][n]; known != nil {
		change(known)
	}
}

// read notes what the store counted, as a worker reads it: the run may be pruned before its life is over.
func (h *holders) read(run workflow.RunID, calls []journal.Record) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range calls {
		if r.Reclaims > h.counted[run].n {
			h.counted[run] = lostCall{r.Key, r.Reclaims}
		}
	}
}

// isOld reports whether another claim of the run came after that of l. Ask before the write: one that came first is fine.
func (h *holders) isOld(run workflow.RunID, l journal.Lease) bool {
	n, err := strconv.ParseInt(l.Token, 10, 64)
	h.mu.Lock()
	defer h.mu.Unlock()
	return err == nil && n < h.newest[run]
}

// write makes a write under lease l, and holds its answer to who had the run before it.
func write[T any](b *workerStore, what string, run workflow.RunID, l journal.Lease, call func() (T, error)) (T, error) {
	isOld := b.held.isOld(run, l)
	out, err := call()
	switch {
	case !isOld:
	case err == nil:
		b.t.Errorf("the store takes %s of a worker that lost the run to another one: %s, lease %s", what, run, l.Token)
	default:
		b.held.refused.Add(1)
	}
	return out, err
}

// Words is the store as the lives read it, which is st with a cancel by the operator.
func (c *Crew) Words(st journal.InlineStore) lives.WordStore {
	return lives.WordStore{InlineStore: st, Cancel: func(run workflow.RunID) error {
		return c.eng.Cancel(c.t.Context(), workflow.RunRef{ID: run})
	}}
}

// Inside is the host of lives.InsideWorkers.
func (c *Crew) Inside(at func(lives.InsidePoint)) lives.InsideHost {
	c.at = at
	return lives.InsideHost{Start: c.start, Work: c.release, Die: c.die, Reset: c.reset}
}

// Moments is the host of lives.Moments.
func (c *Crew) Moments(at func(lives.InsidePoint)) lives.MomentHost {
	c.at = at
	return lives.MomentHost{Start: c.order, Release: c.release, Die: c.die, Letter: c.letter, Repair: c.reset, Prune: c.prune, Hang: c.canHang()}
}

// Repairs is the host of lives.Repairs.
func (c *Crew) Repairs(at func(lives.InsidePoint)) lives.RepairHost {
	c.at = at
	return lives.RepairHost{
		Start: func(order workflow.Flow[int, lives.RepairEnd]) (workflow.RunID, error) {
			h, err := order.Start(c.t.Context(), c.eng, 0)
			return h.Ref().ID, err
		},
		Release: c.release, Die: c.die, Job: c.job, Empty: c.empty,
		Say: func(run workflow.RunID, s workflow.Signal[lives.RepairYes], n int) error {
			return workflow.Send(c.t.Context(), c.eng, workflow.RunRef{ID: run}, s, lives.RepairYes{N: n})
		},
		Hang: c.canHang(), Lease: c.lease,
		Plan: func(run workflow.RunID, req journal.ResetRequest) (journal.ResetPlan, error) {
			return c.eng.PlanReset(c.t.Context(), workflow.RunRef{ID: run}, req)
		},
		Reset: func(run workflow.RunID, req journal.ResetRequest) error {
			return c.eng.Reset(c.t.Context(), workflow.RunRef{ID: run}, req)
		},
	}
}

var errNoAnswer = errors.New("the connection broke")

// badLine is the store over a connection that breaks at a start.
type badLine struct {
	Store
	reply lives.StartReply
}

func (b badLine) Has(c backend.Capability) bool { return hasAll(b.Store, c) }

func (b badLine) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	if b.reply == lives.StartFailed {
		return nil, errNoAnswer
	}
	out, err := b.Store.Create(ctx, runs...)
	if b.reply == lives.StartLost {
		return nil, errNoAnswer
	}
	return out, err
}

func (c *Crew) job(ctx context.Context, fl workflow.Flow[int, int], reply lives.StartReply) (workflow.RunID, error) {
	h, err := fl.Start(ctx, engine.New(badLine{c.db, reply}, engine.StartOnly(), engine.Logger(nil)), 0)
	return h.Ref().ID, err
}

func (c *Crew) start(order workflow.Flow[string, string]) (workflow.RunID, error) {
	h, err := order.Start(c.t.Context(), c.eng, "")
	return h.Ref().ID, err
}

func (c *Crew) order(fl workflow.Flow[lives.MomentState, lives.MomentState], keep bool) (workflow.RunID, error) {
	opts := []workflow.StartOption{workflow.Key("car")}
	if keep {
		opts = append(opts, workflow.KeepKey())
	}
	h, err := fl.Start(c.t.Context(), c.eng, lives.MomentState{}, opts...)
	return h.Ref().ID, err
}

func (c *Crew) reset(run workflow.RunID, from string) error {
	return c.eng.Reset(c.t.Context(), workflow.RunRef{ID: run}, journal.ResetRequest{From: from})
}

func (c *Crew) letter(run workflow.RunID, s workflow.Signal[int], n int) error {
	return workflow.Send(c.t.Context(), c.eng, workflow.RunRef{ID: run}, s, n)
}

// empty sends null from a program that has the flows, as the page of an operator does.
func (c *Crew) empty(run workflow.RunID, s workflow.Signal[lives.RepairYes]) error {
	c.mu.Lock()
	defs := c.defs
	c.mu.Unlock()
	eng := engine.New(c.db, engine.StartOnly(), engine.Logger(nil))
	if err := eng.Worker().Register(defs...); err != nil {
		return err
	}
	return eng.Deliver(c.t.Context(), workflow.RunRef{ID: run}, workflow.Delivery{Signal: s.Name(), Payload: []byte("null")})
}

func (c *Crew) prune() error {
	now, err := c.db.Now(c.t.Context())
	for err == nil {
		var n int
		if n, err = c.eng.Prune(c.t.Context(), now, 100); n == 0 {
			break
		}
	}
	return err
}

// release stops the worker as a deploy does, when there is one, and begins one with these flows beside it.
func (c *Crew) release(defs ...workflow.Definition) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.now != nil {
		c.now.stop()
	}
	for _, old := range c.hung {
		old.stop()
	}
	c.defs = defs
	return c.next()
}

// manyLost is more workers than a life can lose: in which call of an order that limit ends it is not what a life is
// about, and with calls that hang one may well lose five. Crew.holdLost holds the count itself.
const manyLost = 1000

// next begins a worker, in an engine of its own as in a process of its own. c.mu is held.
func (c *Crew) next() error {
	ctx, stop := context.WithCancel(c.t.Context())
	be := &workerStore{Store: c.db, at: c.at, stop: stop, all: &c.all, late: &c.late, held: &c.held, t: c.t}
	w := engine.New(be, append(c.watchers(be), engine.Lease(c.lease), engine.Grace(c.grace), engine.MaxReclaims(manyLost), engine.Logger(nil))...).Worker()
	if err := w.Register(c.defs...); err != nil {
		stop()
		return err
	}
	c.now = be
	c.all.Add(1)
	go func() {
		defer c.all.Done()
		if err := w.Start(ctx); ctx.Err() == nil {
			c.t.Errorf("a worker stopped by itself: %v", err)
		}
	}()
	return nil
}

// watchers are the hooks and the observer of a worker, in which somebody acts too. They may panic, as any code of a
// host may, and a run that is given back for it comes again soon.
func (c *Crew) watchers(be *workerStore) []engine.Option {
	act := func(p lives.InsidePoint) {
		if !be.isDead.Load() {
			c.at(p)
		}
	}
	return []engine.Option{
		engine.Hook(workflow.Hooks{
			Before: func(ctx context.Context, _ workflow.CallInfo) context.Context { act(lives.BeforeTry); return ctx },
			After:  func(context.Context, workflow.CallInfo, workflow.CallResult) { act(lives.AfterTry) },
		}),
		engine.Observe(func(workflow.Observed) { act(lives.Told) }),
		engine.GiveBackDelay(c.lease),
	}
}

// die ends the worker at once: nothing it writes from now on is saved. Another one takes its place.
func (c *Crew) die() {
	c.mu.Lock() // two may say so at one time, and one worker lives after each
	defer c.mu.Unlock()
	c.now.end()
	if err := c.next(); err != nil {
		c.t.Error(err)
	}
}

// hang has the calls of the worker reach the store only after so long, and their answers too. The worker knows
// nothing of it, and may give up on them. Another one begins beside it, and both work from then on.
func (c *Crew) hang() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	long := 2 * c.lease
	c.now.hang(long)
	c.hung = append(c.hung, c.now)
	if err := c.next(); err != nil {
		c.t.Error(err)
	}
	return long
}

// GoHome ends the last worker, and waits for all there were.
func (c *Crew) GoHome() {
	c.mu.Lock()
	c.now.end()
	for _, old := range c.hung {
		old.end()
	}
	c.mu.Unlock()
	c.all.Wait()
	c.holdLost()
}

// clockStep is how much earlier a store may see the end of a lease than the worker, since it may save whole milliseconds.
const clockStep = 5 * time.Millisecond

// holdLost holds the claims to the leases before them, and what the store counted of the workers that each call lost to
// the leases that were over while their worker had not ended its pass.
func (c *Crew) holdLost() {
	c.held.mu.Lock()
	defer c.held.mu.Unlock()
	for run, leases := range c.held.leases {
		lost := 0
		var before *leaseKnown
		for _, token := range slices.Sorted(maps.Keys(leases)) {
			now := leases[token]
			if before != nil && !before.isEnded {
				lost++
				if early := before.until.Sub(now.took); early > clockStep {
					c.t.Errorf("%s went to a new worker under lease %d, %v before the lease of the one before it was over", run, token, early)
				}
			}
			before = now
		}
		call := c.held.counted[run]
		if c.most = max(c.most, call.n); call.n > lost {
			c.t.Errorf("%s of %s counts %d workers that were lost, and there were %d", call.key, run, call.n, lost)
		}
	}
}

// MostLost is how many workers one call lost at most, by the count of the store. Ask after GoHome.
func (c *Crew) MostLost() int { return c.most }

var errWorkerDied = errors.New("the worker died")

// workerStore is the backend as one worker has it. Somebody acts around its calls, and after its death none
// gets through.
type workerStore struct {
	Store
	at     func(lives.InsidePoint)
	stop   context.CancelFunc
	isDead atomic.Bool
	all    *sync.WaitGroup
	late   *atomic.Int64
	held   *holders
	t      testing.TB

	mu   sync.Mutex    // guards gate
	gate chan struct{} // nil, or closed when its calls get through again
}

func (b *workerStore) hang(d time.Duration) {
	gate := make(chan struct{})
	b.mu.Lock()
	b.gate = gate
	b.mu.Unlock()
	time.AfterFunc(d, func() { close(gate) })
}

// waits waits for a line that hangs. late is not nil when ctx ended first: it is closed when the line is there again.
func (b *workerStore) waits(ctx context.Context) (late <-chan struct{}) {
	b.mu.Lock()
	gate := b.gate
	b.mu.Unlock()
	if gate == nil {
		return nil
	}
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return gate
	}
}

func (b *workerStore) Has(c backend.Capability) bool { return hasAll(b.Store, c) }

// hasAll says no to what the methods of a Store leave out.
func hasAll(s Store, c backend.Capability) bool {
	return c != backend.CapTx && c != backend.CapNotify && backend.Has(s, c)
}

func (b *workerStore) end() {
	b.isDead.Store(true)
	b.stop()
}

// around makes one call, with somebody acting before and after it. When the worker gives up on a call that hangs, the
// call comes to the store all the same, later.
func around[T any](ctx context.Context, b *workerStore, before, after lives.InsidePoint, call func(context.Context) (T, error)) (out T, err error) {
	act := func(p lives.InsidePoint) error {
		if p != "" && !b.isDead.Load() {
			b.at(p)
		}
		if b.isDead.Load() {
			return errWorkerDied
		}
		return nil
	}
	if err := act(before); err != nil {
		return out, err
	}
	var none T
	if late := b.waits(ctx); late != nil {
		b.all.Add(1)
		go func() {
			defer b.all.Done()
			<-late
			b.late.Add(1)
			_, _ = call(context.WithoutCancel(ctx))
		}()
		return none, context.Cause(ctx)
	}
	out, err = call(ctx)
	if died := act(after); died != nil {
		return none, died // the answer never came
	}
	if b.waits(ctx) != nil {
		return none, context.Cause(ctx)
	}
	return out, err
}

type claimAnswer struct {
	runs    []backend.Claimed
	changes []journal.Change
}

func (b *workerStore) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	took := func(ctx context.Context) (claimAnswer, error) {
		asked := time.Now()
		runs, changes, err := b.Store.Claim(ctx, req)
		for _, r := range runs {
			b.held.took(r.Row.ID, r.Lease, asked, req.Lease)
		}
		return claimAnswer{runs, changes}, err
	}
	out, err := around(ctx, b, lives.BeforeBegin, lives.AfterBegin, took)
	return out.runs, out.changes, err
}

func (b *workerStore) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	return around(ctx, b, "", lives.AfterRead, func(ctx context.Context) (journal.Snapshot, error) {
		snap, err := b.Store.Snapshot(ctx, run)
		b.held.read(run, snap.Records)
		return snap, err
	})
}

func (b *workerStore) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	_, err := around(ctx, b, lives.BeforePut, lives.AfterPut, func(ctx context.Context) (bool, error) {
		return write(b, "a save", run, l, func() (bool, error) { return true, b.Store.Put(ctx, run, l, recs...) })
	})
	if errors.Is(err, journal.ErrWithdrawn) {
		b.at(lives.Withdrawn)
	}
	return err
}

func (b *workerStore) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	return around(ctx, b, lives.BeforeSettle, lives.AfterSettle, func(ctx context.Context) ([]journal.Change, error) {
		return write(b, "the end", s.Run, l, func() ([]journal.Change, error) {
			changes, err := b.Store.Settle(ctx, l, s)
			if err == nil {
				b.held.with(s.Run, l, func(k *leaseKnown) { k.isEnded = true })
			}
			return changes, err
		})
	})
}

func (b *workerStore) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	return around(ctx, b, lives.BeforeRenew, lives.AfterRenew, func(ctx context.Context) (bool, error) {
		return write(b, "a renewal", run, l, func() (bool, error) {
			asked := time.Now()
			isCancelled, err := b.Store.Renew(ctx, run, l, d)
			if err == nil {
				b.held.with(run, l, func(k *leaseKnown) { k.until = asked.Add(d) })
			}
			return isCancelled, err
		})
	})
}

type admitAnswer struct {
	isIn    bool
	changes []journal.Change
}

func (b *workerStore) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	out, err := around(ctx, b, lives.BeforeAdmit, lives.AfterAdmit, func(ctx context.Context) (admitAnswer, error) {
		isIn, changes, err := b.Store.Admit(ctx, a)
		if !isIn && err == nil { // the store gave the run back itself: a limit is full, or the run was moved
			b.held.with(a.Run, a.Lease, func(k *leaseKnown) { k.isEnded = true })
		}
		return admitAnswer{isIn, changes}, err
	})
	return out.isIn, out.changes, err
}

func (b *workerStore) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	return around(ctx, b, "", "", func(ctx context.Context) ([]backend.Created, error) { return b.Store.Create(ctx, runs...) })
}

func (b *workerStore) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	return around(ctx, b, "", "", func(ctx context.Context) ([]journal.Change, error) { return b.Store.Deliver(ctx, run, sig) })
}
