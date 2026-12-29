package engine_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// A pass that winds down past its lease after a cancel request (a call that
// ignores its ctx) keeps renewing until it returns: no other worker claims
// the run meanwhile, the call runs once, and the pass's own settle ends the
// run: its body finished anyway, so the run is done.
func TestLeaseKeptAfterCancelRequest(t *testing.T) {
	const lease = 1500 * time.Millisecond
	r := newRig(t, engine.Lease(lease), engine.GiveBackDelay(20*time.Millisecond))
	var entered atomic.Int32
	started := make(chan struct{}, 4)
	fl := workflow.Define("keep-after-cancel", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "stubborn", func(context.Context) (out, error) {
			entered.Add(1)
			started <- struct{}{}
			time.Sleep(3 * lease) // ignores its ctx
			return out{N: 1}, nil
		})
	})
	r.worker(r.eng, defs(fl))
	r.worker(r.engine(engine.Lease(lease), engine.GiveBackDelay(20*time.Millisecond)), defs(fl)) // a second process ready to claim
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, started, "the step")
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	got, err := h.Result(r.ctx) // the holder's own settle: its body finished, so done
	if err != nil || got.N != 1 {
		t.Fatalf("result %+v, %v; want the holder's done with N=1 (a second claim ends it cancelled)", got, err)
	}
	time.Sleep(lease) // a second claim would have entered the call by now
	if n := entered.Load(); n != 1 {
		t.Fatalf("the call was entered %d times, want 1", n)
	}
}
