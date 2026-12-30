package engine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// raced puts a worker's work inside one Engine.Cancel: between runs after the
// Cancel's read of the run and before its write, and when settled is set the
// write returns only once the run is cancelled.
type raced struct {
	*memory.Backend
	armed   atomic.Bool
	between func()
	settled bool
}

func (b *raced) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	row, err := b.Backend.Get(ctx, ref)
	if b.armed.CompareAndSwap(true, false) && b.between != nil {
		b.between()
	}
	return row, err
}

func (b *raced) Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	cs, err := b.Backend.Cancel(ctx, id)
	if b.settled && err == nil {
		within(waitMax, func() bool {
			row, gerr := b.Backend.Get(ctx, workflow.RunRef{ID: id})
			return gerr != nil || row.Status == journal.RunCancelled || ctx.Err() != nil
		})
	}
	return cs, err
}

// One cancelled run sends one cancelled notice, from whichever write ended
// it: the pass's when a worker claimed the run between the Cancel's read and
// its write, even when that pass ended the run before the Cancel returned,
// and the Cancel's own when no pass held the run.
func TestCancelNoticesOnce(t *testing.T) {
	t.Run("claimed between the read and the write", func(t *testing.T) { cancelNotices(t, true, true) })
	t.Run("running before the read", func(t *testing.T) { cancelNotices(t, true, false) })
	t.Run("queued", func(t *testing.T) { cancelNotices(t, false, false) })
}

func cancelNotices(t *testing.T, byPass, claimInside bool) {
	var ns notices
	be := &raced{Backend: memory.New(), settled: byPass}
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
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	id := h.Ref().ID
	claim := func() {
		r.worker(r.eng, defs(fl))
		recv(t, entered, "the step")
	}
	switch {
	case claimInside:
		be.between = claim
	case byPass:
		claim()
	}
	be.armed.Store(true)
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.eventually("the cancelled notice", func() bool { return ns.count(id, journal.RunCancelled) >= 1 })
	if byPass {
		r.idle(r.eng)
	}
	if n := ns.count(id, journal.RunCancelled); n != 1 {
		t.Fatalf("%d cancelled notices, want one", n)
	}
	if got := ns.first(id, journal.RunCancelled).Pass != ""; got != byPass {
		t.Fatalf("the notice came from the pass: %v, want %v", got, byPass)
	}
}
