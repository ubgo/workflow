package engine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// lateGet stands for a run a worker holds while a Cancel reads it. With
// stale set, its next Get reads the run as queued, as if the claim came after
// the read. With slow at 2, the Get after next waits until the pass has ended
// the run, as if the pass ended it before the Cancel read it again.
type lateGet struct {
	*memory.Backend
	stale atomic.Bool
	slow  atomic.Int32
}

func (b *lateGet) Get(ctx context.Context, ref workflow.RunRef) (engine.RunRow, error) {
	row, err := b.Backend.Get(ctx, ref)
	switch {
	case err != nil:
	case b.stale.CompareAndSwap(true, false):
		row.Status = journal.RunQueued
	case b.slow.CompareAndSwap(2, 1):
	case b.slow.CompareAndSwap(1, 0):
		for row.Status != journal.RunCancelled && ctx.Err() == nil {
			time.Sleep(5 * time.Millisecond)
			row, err = b.Backend.Get(ctx, ref)
		}
	}
	return row, err
}

// A cancel that reaches a run its pass holds only asks: the pass ends it and
// sends the one cancelled notice, both when the Cancel read the run as queued
// before a worker claimed it and when the pass ended it before the Cancel
// read it again.
func TestCancelOfAClaimedRunNoticesOnce(t *testing.T) {
	cases := map[string]func(*lateGet){
		"claimed after the read":  func(b *lateGet) { b.stale.Store(true) },
		"ended before the reread": func(b *lateGet) { b.slow.Store(2) },
	}
	for name, arm := range cases {
		t.Run(name, func(t *testing.T) { cancelHeldRun(t, arm) })
	}
}

func cancelHeldRun(t *testing.T, arm func(*lateGet)) {
	var ns notices
	be := &lateGet{Backend: memory.New()}
	r := newRig(t)
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), engine.Lease(time.Second), engine.Log(r.log), engine.Observe(ns.observe))
	entered := make(chan struct{})
	fl := workflow.Define("cr-hold", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "hold", func(ctx context.Context) (out, error) {
			close(entered)
			<-ctx.Done()
			return out{}, ctx.Err()
		})
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	<-entered
	arm(be)
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.eventually("the run cancelled", func() bool { return ns.count(h.Ref().ID, journal.RunCancelled) >= 1 })
	r.idle(r.eng)
	if n := ns.count(h.Ref().ID, journal.RunCancelled); n != 1 {
		t.Fatalf("%d cancelled notices, want the pass's one", n)
	}
}
