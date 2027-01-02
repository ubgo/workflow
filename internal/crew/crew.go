// Package crew has the workers that play a life of package lives: one at a time, over any backend. Somebody else
// acts around each call that they make of it, and they die or are replaced in the middle of anything.
package crew

import (
	"context"
	"errors"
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

	mu  sync.Mutex   // guards now
	now *workerStore // the backend of the worker that lives
	all sync.WaitGroup
}

// New makes a crew with nobody at work yet, whose workers have these times.
func New(t testing.TB, db Store, grace, lease time.Duration) *Crew {
	return &Crew{t: t, db: db, eng: engine.New(db, engine.StartOnly(), engine.Logger(nil)), grace: grace, lease: lease}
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
	return lives.MomentHost{Start: c.order, Release: c.release, Die: c.die, Letter: c.letter, Repair: c.reset, Prune: c.prune}
}

// Repairs is the host of lives.Repairs.
func (c *Crew) Repairs(at func(lives.InsidePoint)) lives.RepairHost {
	c.at = at
	return lives.RepairHost{
		Start: func(order workflow.Flow[int, lives.RepairEnd]) (workflow.RunID, error) {
			h, err := order.Start(c.t.Context(), c.eng, 0)
			return h.Ref().ID, err
		},
		Release: c.release, Die: c.die, Say: c.letter, Job: c.job,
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
	c.defs = defs
	return c.next()
}

// next begins a worker, in an engine of its own as in a process of its own. c.mu is held.
func (c *Crew) next() error {
	ctx, stop := context.WithCancel(c.t.Context())
	be := &workerStore{Store: c.db, at: c.at, stop: stop}
	w := engine.New(be, engine.Lease(c.lease), engine.Grace(c.grace), engine.Logger(nil)).Worker()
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

// die ends the worker at once: nothing it writes from now on is saved. Another one takes its place.
func (c *Crew) die() {
	c.mu.Lock() // two may say so at one time, and one worker lives after each
	defer c.mu.Unlock()
	c.now.end()
	if err := c.next(); err != nil {
		c.t.Error(err)
	}
}

// GoHome ends the last worker, and waits for all there were.
func (c *Crew) GoHome() {
	c.mu.Lock()
	c.now.end()
	c.mu.Unlock()
	c.all.Wait()
}

var errWorkerDied = errors.New("the worker died")

// workerStore is the backend as one worker has it. Somebody acts around its calls, and after its death none
// gets through.
type workerStore struct {
	Store
	at     func(lives.InsidePoint)
	stop   context.CancelFunc
	isDead atomic.Bool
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

// around makes one call, with somebody acting before and after it.
func around[T any](b *workerStore, before, after lives.InsidePoint, call func() (T, error)) (out T, err error) {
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
	out, err = call()
	if died := act(after); died != nil {
		var none T
		return none, died // the answer never came
	}
	return out, err
}

type claimAnswer struct {
	runs    []backend.Claimed
	changes []journal.Change
}

func (b *workerStore) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	took := func() (claimAnswer, error) {
		runs, changes, err := b.Store.Claim(ctx, req)
		return claimAnswer{runs, changes}, err
	}
	out, err := around(b, lives.BeforeBegin, lives.AfterBegin, took)
	return out.runs, out.changes, err
}

func (b *workerStore) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	return around(b, "", lives.AfterRead, func() (journal.Snapshot, error) { return b.Store.Snapshot(ctx, run) })
}

func (b *workerStore) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	_, err := around(b, lives.BeforePut, lives.AfterPut, func() (bool, error) { return true, b.Store.Put(ctx, run, l, recs...) })
	if errors.Is(err, journal.ErrWithdrawn) {
		b.at(lives.Withdrawn)
	}
	return err
}

func (b *workerStore) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	return around(b, lives.BeforeSettle, lives.AfterSettle, func() ([]journal.Change, error) { return b.Store.Settle(ctx, l, s) })
}

func (b *workerStore) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	return around(b, lives.BeforeRenew, lives.AfterRenew, func() (bool, error) { return b.Store.Renew(ctx, run, l, d) })
}

type admitAnswer struct {
	isIn    bool
	changes []journal.Change
}

func (b *workerStore) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	out, err := around(b, lives.BeforeAdmit, lives.AfterAdmit, func() (admitAnswer, error) {
		isIn, changes, err := b.Store.Admit(ctx, a)
		return admitAnswer{isIn, changes}, err
	})
	return out.isIn, out.changes, err
}

func (b *workerStore) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	return around(b, "", "", func() ([]backend.Created, error) { return b.Store.Create(ctx, runs...) })
}

func (b *workerStore) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	return around(b, "", "", func() ([]journal.Change, error) { return b.Store.Deliver(ctx, run, sig) })
}
