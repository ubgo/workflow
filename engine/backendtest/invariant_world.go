package backendtest

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// invWorld is one round: the engines, what the test started and what it
// saw.
type invWorld struct {
	t    *testing.T
	be   *heard
	rnd  *rand.Rand
	engs []*engine.Engine
	defs []workflow.Definition
	flow workflow.Flow[invIn, string]
	sig  workflow.Signal[int]

	mu      sync.Mutex
	errs    []string
	caps    map[string][]invCap                // per key: the caps in force over time
	live    map[string]map[int]time.Time       // per key: started runs not seen final, by N
	entered map[int]bool                       // runs that have entered a call: they won their slots
	running map[string]map[workflow.RunID]int  // per key: runs inside a call now
	callCtx map[workflow.RunID]context.Context // the ctx of a run's call while it is inside one
	ids     map[int]workflow.RunID             // N to run
	waits   map[workflow.RunID]bool            // runs that wait for the signal
	workers []*invWorker
	stalls  int
	round   context.Context // ends when the round's workers are told to stop
	peak    int
	invOperated
}

// invLookEvery is how many looks of the workers lie between two readings of all
// runs, which take the backend from the workers.
const invLookEvery = 15

// heard is a backend with all its abilities that counts what the workers ask of
// it: the events the round's pace is made of.
type heard struct {
	backend.Backend
	backend.Limiter
	backend.Querier
	backend.Viewer
	backend.Lister
	backend.Pruner
	backend.Pauser
	backend.Mover
	backend.BulkMover
	backend.NodeKeeper
	backend.NeedLister
	backend.FlowVersioner
	backend.Scheduler
	backend.TxBackend
	backend.Notifier

	news broadcast
	mu   sync.Mutex
	// all counts the looks for work that began, and the looks, settlements and
	// renewals that ended.
	all     int
	claims  int                    // the looks for work that ended
	renewed map[workflow.RunID]int // renewals of a run's lease
	taken   map[workflow.RunID]int // claims of a run, and ends by a claim
}

// hear makes a heard of be. An ability be lacks stays nil.
func hear(be backend.Backend) *heard {
	b := &heard{Backend: be, renewed: map[workflow.RunID]int{}, taken: map[workflow.RunID]int{}}
	b.Limiter, _ = be.(backend.Limiter)
	b.Querier, _ = be.(backend.Querier)
	b.Viewer, _ = be.(backend.Viewer)
	b.Lister, _ = be.(backend.Lister)
	b.Pruner, _ = be.(backend.Pruner)
	b.Pauser, _ = be.(backend.Pauser)
	b.Mover, _ = be.(backend.Mover)
	b.BulkMover, _ = be.(backend.BulkMover)
	b.NodeKeeper, _ = be.(backend.NodeKeeper)
	b.NeedLister, _ = be.(backend.NeedLister)
	b.FlowVersioner, _ = be.(backend.FlowVersioner)
	b.Scheduler, _ = be.(backend.Scheduler)
	b.TxBackend, _ = be.(backend.TxBackend)
	b.Notifier, _ = be.(backend.Notifier)
	return b
}

// Has answers for the backend inside: an ability it lacks is a nil field here.
func (b *heard) Has(c backend.Capability) bool { return backend.Has(b.Backend, c) }

func (b *heard) Features() journal.Features { return backend.Features(b.Backend) }

func (b *heard) Claim(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	b.event()
	got, cs, err := b.Backend.Claim(ctx, q)
	defer b.event() // after the unlock
	b.mu.Lock()
	defer b.mu.Unlock()
	b.claims++
	for _, c := range got {
		b.taken[c.Row.ID]++
	}
	for _, c := range cs {
		b.taken[c.Run]++
	}
	return got, cs, err
}

func (b *heard) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	cancel, err := b.Backend.Renew(ctx, run, l, d)
	defer b.event()
	if err == nil {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.renewed[run]++
	}
	return cancel, err
}

func (b *heard) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	defer b.event()
	return b.Backend.Settle(ctx, l, s)
}

// event counts one more thing the workers and the backend did.
func (b *heard) event() {
	defer b.news.tell() // after the unlock
	b.mu.Lock()
	defer b.mu.Unlock()
	b.all++
}

// events waits until the workers and the backend did n more things.
func (b *heard) events(ctx context.Context, n int) { b.more(ctx, &b.all, n) }

// looks waits until the workers looked for work n more times, and reports whether
// they did before ctx ended.
func (b *heard) looks(ctx context.Context, n int) bool {
	return b.more(ctx, &b.claims, n)
}

// more waits until the counter has grown by n.
func (b *heard) more(ctx context.Context, counter *int, n int) bool {
	count := func() int { b.mu.Lock(); defer b.mu.Unlock(); return *counter }
	from := count()
	return b.news.within(ctx, invEndLimit, func() bool { return count() >= from+n }) && ctx.Err() == nil
}

// invOverlap is how many looks of the workers a stalled call stays after it lost
// its run, so that the pass that has the run now makes its calls meanwhile: two
// calls at once are what the test must be able to see.
const invOverlap = 60

// outlast waits until the lease a call of run began under is surely over: it was
// renewed six times, a third of a lease apart, or the call lost its run, since a
// claim took the run or ended it, or its pass was told to stop. After a loss it
// waits for invOverlap more looks. It never ends before two leases are over, so
// that a call also comes back late, after another pass has begun. It reports
// false when none of this came; the end of the round ends it too.
func (b *heard) outlast(round, call context.Context, run workflow.RunID) bool {
	b.mu.Lock()
	began, renewed, taken, lost := time.Now(), b.renewed[run], b.taken[run], -1
	b.mu.Unlock()
	return b.news.within(round, invEndLimit, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		if lost < 0 && (call.Err() != nil || b.taken[run] > taken) {
			lost = b.claims
		}
		if time.Since(began) < 2*invLease {
			return false
		}
		if lost >= 0 {
			return b.claims >= lost+invOverlap
		}
		return b.renewed[run] >= renewed+6
	}) || round.Err() != nil
}

// invCap is a cap of a limit key, in force since at.
type invCap struct {
	at time.Time
	l  backend.Limit
}

// invWorker is a worker that runs, and done gets the answer of its Start.
type invWorker struct {
	w    *engine.Worker
	done chan error
}

// failf notes a broken invariant.
func (iw *invWorld) failf(format string, args ...any) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	iw.errs = append(iw.errs, fmt.Sprintf(format, args...))
}

// startWorker starts worker i on its engine.
func (iw *invWorld) startWorker(ctx context.Context, i int) *invWorker {
	w := iw.engs[i].Worker(engine.Slots(4))
	if err := w.Register(iw.defs...); err != nil {
		iw.t.Fatal(err)
	}
	iwk := &invWorker{w: w, done: make(chan error, 1)}
	go func() { iwk.done <- w.Start(ctx) }()
	return iwk
}

// stopWorker stops a random worker in the middle of its passes, as a
// shutdown does, and starts a fresh one in its place.
func (iw *invWorld) stopWorker(ctx context.Context) {
	iw.mu.Lock()
	i := iw.rnd.Intn(len(iw.workers))
	old := iw.workers[i]
	iw.mu.Unlock()
	dctx, cancel := context.WithTimeout(ctx, 5*time.Millisecond)
	_ = old.w.Drain(dctx)
	cancel()
	select {
	case err := <-old.done:
		if err != nil && ctx.Err() == nil {
			iw.failf("worker %d stopped with %v", i, err)
		}
	case <-time.After(invEndLimit):
		iw.failf("worker %d did not stop after Drain", i)
		return
	}
	w := iw.startWorker(ctx, i)
	iw.mu.Lock()
	iw.workers[i] = w
	iw.mu.Unlock()
	iw.count("worker stopped", nil)
}

// sweep forgets the live entries of runs that reached a final status.
func (iw *invWorld) sweep(ctx context.Context) {
	iw.mu.Lock()
	type ent struct {
		key string
		n   int
		id  workflow.RunID
		at  int // resets of the run, begun and ended
	}
	var ents []ent
	for k, m := range iw.live {
		for n := range m {
			if id, ok := iw.ids[n]; ok && iw.resets[n]%2 == 0 {
				ents = append(ents, ent{k, n, id, iw.resets[n]})
			}
		}
	}
	iw.mu.Unlock()
	for _, e := range ents {
		row, err := iw.be.Get(ctx, workflow.RunRef{ID: e.id})
		if err == nil && row.Status.Ended() {
			iw.mu.Lock()
			if iw.resets[e.n] == e.at { // no reset made it live again since
				delete(iw.live[e.key], e.n)
				delete(iw.ids, e.n)
			}
			iw.mu.Unlock()
		}
	}
}

// finish lifts every limit and the pause, sends every waiting run its signal, resumes
// what failed, and waits until every run of the backend, children included, has ended.
func (iw *invWorld) finish(ctx context.Context) {
	iw.unpause(ctx)
	for _, k := range invKeys {
		iw.mu.Lock()
		iw.caps[k] = append(iw.caps[k], invCap{at: time.Now(), l: backend.NoLimit})
		iw.mu.Unlock()
		if err := iw.engs[0].SetLimit(ctx, k, backend.NoLimit); err != nil {
			iw.failf("lift limit %s: %v", k, err)
		}
	}
	iw.mu.Lock()
	var waits []workflow.RunID
	for id := range iw.waits {
		waits = append(waits, id)
	}
	iw.mu.Unlock()
	for _, id := range waits {
		err := workflow.Send(ctx, iw.engs[0], workflow.RunRef{ID: id}, iw.sig, 2, workflow.DeliveryID("final"))
		if err != nil && !errors.Is(err, workflow.ErrRunEnded) {
			iw.failf("final signal %s: %v", id, err)
		}
	}
	var open []backend.RunRow
	// a look lists every run: looks close together would take the database from
	// the workers, and leases would run out
	end := time.Now().Add(invEndLimit)
	for goesOn := true; goesOn; goesOn = goesOn && time.Now().Before(end) {
		if goesOn = iw.be.looks(ctx, invLookEvery); !goesOn {
			iw.failf("the workers looked for work fewer than %d times in %s", invLookEvery, invEndLimit)
		}
		if open = iw.open(ctx); len(open) == 0 {
			return
		}
		for _, r := range open {
			switch {
			case r.Status != journal.RunFailed:
			case iw.failedAsMeant(r.ID):
				iw.resume(ctx, r.ID)
			default:
				iw.failf("run %s of flow %s failed, though nothing in it does: %+v", r.ID, r.Flow, r.Err)
				return
			}
		}
	}
	for _, r := range open[:min(len(open), 10)] {
		iw.failf("run lost: %s (%s) is %s, due %v, waits %v, needs %v", r.ID, r.Flow, r.Status, r.DueAt, r.Waits, r.NeedsKey)
	}
}

// open lists every run of the backend that has not ended. A failed or changed run
// counts as open: the runs that fail here do so once, and are resumed.
func (iw *invWorld) open(ctx context.Context) []backend.RunRow {
	var out []backend.RunRow
	q := backend.RunQuery{Limit: 500}
	for {
		page, err := iw.engs[0].Query(ctx, q)
		if err != nil {
			iw.failf("query: %v", err)
			return nil
		}
		for _, r := range page.Runs {
			if !r.Status.Ended() {
				out = append(out, r)
			}
		}
		if page.Next == "" {
			return out
		}
		q.After = page.Next
	}
}

func (iw *invWorld) liveCount() int {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	c := 0
	for _, m := range iw.live {
		c += len(m)
	}
	return c
}
