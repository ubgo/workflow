//go:build go1.25

package contracttest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest/lives"
	"github.com/ubgo/workflow/memory"
)

// Workers play an order while somebody else acts at any call of their backend: at a claim, a renewal, a
// save, and the write that gives a run back. An operator resets or cancels a child, the order is cancelled, or
// the worker dies there and another one goes on. A charge at work is not made again while no worker dies, the
// order comes to its end, and what it heard of its children is what they came to (lives.InsideWorkers).
func TestActsAtAnyCallOfAWorkerChangeNothingElse(t *testing.T) {
	t.Parallel()
	if share := shareOf(t); !share.Has(3) {
		t.Skip("another share plays them")
	}
	const grace = 5 * time.Second
	var all lives.Tally
	for seed := range int64(6000) {
		synctest.Test(t, func(t *testing.T) {
			db := memory.New()
			c := &crew{t: t, db: db, eng: engine.New(db, engine.StartOnly(), engine.Logger(nil)), grace: grace}
			st := lives.WordStore{InlineStore: db.Inline(), Cancel: func(run workflow.RunID) error {
				_, err := db.Cancel(t.Context(), run)
				return err
			}}
			life := lives.InsideWorkers(t, st, seed, grace, func(at func(lives.InsidePoint)) lives.InsideHost {
				c.at = at
				return lives.InsideHost{Start: c.start, Work: c.work, Die: c.die, Reset: c.reset}
			})
			synctest.Wait() // nobody is in the middle of an act
			c.goHome()
			all.Add(life)
		})
	}
	all.Report(t, lives.InsideWorkerStories())
}

// crew is one worker at a time on one backend.
type crew struct {
	t     *testing.T
	db    *memory.Backend
	eng   *engine.Engine // the operator's
	grace time.Duration
	at    func(lives.InsidePoint)
	defs  []workflow.Definition

	mu  sync.Mutex   // guards now
	now *workerStore // the backend of the worker that lives
	all sync.WaitGroup
}

func (c *crew) start(order workflow.Flow[string, string]) (workflow.RunID, error) {
	h, err := order.Start(c.t.Context(), c.eng, "")
	return h.Ref().ID, err
}

func (c *crew) reset(run workflow.RunID, from string) error {
	return c.eng.Reset(c.t.Context(), workflow.RunRef{ID: run}, journal.ResetRequest{From: from})
}

// work begins the first worker.
func (c *crew) work(defs ...workflow.Definition) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.defs = defs
	return c.next()
}

// next begins a worker, in an engine of its own as in a process of its own. c.mu is held.
func (c *crew) next() error {
	ctx, stop := context.WithCancel(c.t.Context())
	be := &workerStore{Backend: c.db, at: c.at, stop: stop}
	w := engine.New(be, engine.Lease(2*c.grace), engine.Grace(c.grace), engine.Logger(nil)).Worker()
	if err := w.Register(c.defs...); err != nil {
		stop()
		return err
	}
	c.now = be
	c.all.Go(func() {
		if err := w.Start(ctx); ctx.Err() == nil {
			c.t.Errorf("a worker stopped by itself: %v", err)
		}
	})
	return nil
}

// die ends the worker at once: nothing it writes from now on is saved. Another one takes its place.
func (c *crew) die() {
	c.mu.Lock() // two may say so at one time, and one worker lives after each
	defer c.mu.Unlock()
	c.now.end()
	if err := c.next(); err != nil {
		c.t.Error(err)
	}
}

func (c *crew) goHome() {
	c.mu.Lock()
	c.now.end()
	c.mu.Unlock()
	c.all.Wait()
}

var errWorkerDied = errors.New("the worker died")

// workerStore is the backend as one worker has it. Somebody acts around its calls, and after its death none
// gets through.
type workerStore struct {
	*memory.Backend
	at     func(lives.InsidePoint)
	stop   context.CancelFunc
	isDead atomic.Bool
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
		runs, changes, err := b.Backend.Claim(ctx, req)
		return claimAnswer{runs, changes}, err
	}
	out, err := around(b, lives.BeforeBegin, lives.AfterBegin, took)
	return out.runs, out.changes, err
}

func (b *workerStore) Snapshot(ctx context.Context, run workflow.RunID) (journal.Snapshot, error) {
	return around(b, "", lives.AfterRead, func() (journal.Snapshot, error) { return b.Backend.Snapshot(ctx, run) })
}

func (b *workerStore) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	_, err := around(b, lives.BeforePut, lives.AfterPut, func() (bool, error) { return true, b.Backend.Put(ctx, run, l, recs...) })
	if errors.Is(err, journal.ErrWithdrawn) {
		b.at(lives.Withdrawn)
	}
	return err
}

func (b *workerStore) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	return around(b, lives.BeforeSettle, lives.AfterSettle, func() ([]journal.Change, error) { return b.Backend.Settle(ctx, l, s) })
}

func (b *workerStore) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	return around(b, lives.BeforeRenew, lives.AfterRenew, func() (bool, error) { return b.Backend.Renew(ctx, run, l, d) })
}

type admitAnswer struct {
	isIn    bool
	changes []journal.Change
}

func (b *workerStore) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	out, err := around(b, lives.BeforeAdmit, lives.AfterAdmit, func() (admitAnswer, error) {
		isIn, changes, err := b.Backend.Admit(ctx, a)
		return admitAnswer{isIn, changes}, err
	})
	return out.isIn, out.changes, err
}

func (b *workerStore) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	return around(b, "", "", func() ([]backend.Created, error) { return b.Backend.Create(ctx, runs...) })
}

func (b *workerStore) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	return around(b, "", "", func() ([]journal.Change, error) { return b.Backend.Deliver(ctx, run, sig) })
}
