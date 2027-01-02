// Package overtime is for tests of children that stop after their call timed out, under
// workflow.RunInline.
package overtime

import (
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// Store is a store, and the clock of a RunInline over it. A child runs inside the pass of its
// parent there, so its end is kept back until that pass is over: for the parent the child
// still runs, and its time is up.
type Store struct {
	journal.InlineStore
	slow map[workflow.RunID]time.Duration // the children whose end is kept back, and the time of their Call
	kept []keptEnd
	on   *Clock
	late time.Duration // how far the clock of the parent is ahead, past the time of the call
}

type keptEnd struct {
	lease journal.Lease
	set   journal.Settlement
	asked bool // it was asked to stop
}

// New is that store over another one.
func New(st journal.InlineStore) *Store { return NewOn(st, &Clock{}) }

// NewOn is New for a store that reads the clock too: what a store stamps itself and what the
// pass stamps have to be of one time.
func NewOn(st journal.InlineStore, on *Clock) *Store {
	return &Store{InlineStore: st, on: on, slow: map[workflow.RunID]time.Duration{}}
}

// Clock is the real clock, moved ahead by what was let pass.
type Clock struct {
	clock.Real
	ahead atomic.Int64
}

// Now is the real time and what was let pass.
func (c *Clock) Now() time.Time { return time.Now().Add(time.Duration(c.ahead.Load())) }

// Pass lets time go by, for all that follows.
func (c *Clock) Pass(d time.Duration) { c.ahead.Add(int64(d)) }

// KeepBack is called by the body of a child whose end is to come too late for its Call,
// which has this time.
func (o *Store) KeepBack(ctx workflow.Ctx, callTime time.Duration) {
	o.slow[workflow.Info(ctx).Ref.ID] = callTime
}

// Now is the time of the pass. The time of the call is over for as long as the call has not
// failed.
func (o *Store) Now() time.Time {
	return o.now().Add(o.late)
}

func (o *Store) now() time.Time { return o.on.Now() }

// Pass lets time go by, for all that follows.
func (o *Store) Pass(d time.Duration) { o.on.Pass(d) }

// NewTimer is one of the real clock.
func (*Store) NewTimer(d time.Duration) clock.Timer { return clock.Real{}.NewTimer(d) }

// Settle keeps back the end of a slow child.
func (o *Store) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	ends := slices.Contains([]journal.RunStatus{journal.RunDone, journal.RunFailed, journal.RunCancelled}, s.Status)
	callTime, isSlow := o.slow[s.Run]
	if !isSlow || !ends || s.Continue != nil || s.Abandon {
		return o.InlineStore.Settle(ctx, l, s)
	}
	delete(o.slow, s.Run)
	o.kept, o.late = append(o.kept, keptEnd{lease: l, set: s}), 2*callTime
	return nil, nil
}

func (o *Store) isKept(run workflow.RunID) bool {
	return slices.ContainsFunc(o.kept, func(k keptEnd) bool { return k.set.Run == run })
}

// View says that a child whose end is kept back is due at no time: it runs, so nobody starts
// a pass of it now.
func (o *Store) View(ctx context.Context, run workflow.RunID) (journal.View, error) {
	v, err := o.InlineStore.View(ctx, run)
	if o.isKept(run) {
		v.DueAt, v.Waits = time.Time{}, nil
	}
	return v, err
}

// Begin refuses an operator a child that still runs: its call only asks it to stop.
func (o *Store) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if i := slices.IndexFunc(o.kept, func(k keptEnd) bool { return k.set.Run == req.Run }); req.Operator && i >= 0 {
		o.kept[i].asked = true
		return journal.Begun{}, workflow.ErrNotFound
	}
	return o.InlineStore.Begin(ctx, req)
}

// Put saves what the parent wrote. Once it saved the failed call, its clock is right again.
func (o *Store) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	recs = slices.Clone(recs)
	for i, r := range recs {
		if o.late > 0 && r.Kind == journal.KindCall && r.Status == journal.StatusFailed {
			o.late = 0
			recs[i].Ended = o.now()
		}
	}
	return o.InlineStore.Put(ctx, run, l, recs...)
}

// Stop lets the children stop now, and returns how each ended: one that was asked to stop is
// cancelled unless it was done. It is called when the pass of the parent is over, or when its
// process died, which a child on another worker outlives.
func (o *Store) Stop(ctx context.Context) (ended []journal.RunStatus, err error) {
	for _, k := range o.kept {
		if k.asked && k.set.Status != journal.RunDone {
			k.set.Status = journal.RunCancelled
		}
		k.set.Now = o.now()
		if _, err := o.InlineStore.Settle(ctx, k.lease, k.set); err != nil {
			return nil, err
		}
		ended = append(ended, k.set.Status)
	}
	o.slow, o.kept, o.late = map[workflow.RunID]time.Duration{}, nil, 0
	return ended, nil
}
