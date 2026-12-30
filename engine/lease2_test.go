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

// renews is a backend that counts the renewals it answered, and refuses one
// whose ctx is over, as a database does.
type renews struct {
	*memory.Backend
	n atomic.Int64
}

func (b *renews) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	cancel, err := b.Backend.Renew(ctx, run, l, d)
	b.n.Add(1)
	return cancel, err
}

// A pass that winds down past its lease after a cancel request (a call that
// ignores its ctx) keeps renewing until it returns: no other worker claims
// the run meanwhile, the call runs once, and the pass's own settle ends the
// run: its body finished anyway, so the run is done.
func TestLeaseKeptAfterCancelRequest(t *testing.T) {
	const lease = 30 * time.Second
	r := newFakeRig(t)
	be := &renews{Backend: r.be}
	opts := []engine.Option{engine.Clock(r.fk), engine.Log(r.log), engine.Lease(lease), engine.GiveBackDelay(20 * time.Millisecond)}
	r.eng = engine.New(be, opts...)
	other := engine.New(be, opts...)
	var entered atomic.Int32
	started, release := make(chan struct{}, 4), make(chan struct{})
	fl := workflow.Define("keep-after-cancel", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "stubborn", func(context.Context) (out, error) {
			entered.Add(1)
			started <- struct{}{}
			hold(t, release) // ignores its ctx
			return out{N: 1}, nil
		})
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, started, "the step")
	r.worker(other, defs(fl)) // a second process ready to claim
	if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	for i := range 36 { // three leases in small steps, a renewal in each third of a lease
		r.fk.Advance(lease / 12)
		r.eventually("the renewals due by now", func() bool { return be.n.Load() >= int64(i+1)/4 })
		r.idle(other) // it looked for work at this time and took none
	}
	close(release)
	got, err := h.Result(r.ctx) // the holder's own settle: its body finished, so done
	if err != nil || got.N != 1 {
		t.Fatalf("result %+v, %v; want the holder's done with N=1 (a second claim ends it cancelled)", got, err)
	}
	r.fk.Advance(lease)
	r.idle(r.eng)
	r.idle(other) // a second claim would have entered the call by now
	if n := entered.Load(); n != 1 {
		t.Fatalf("the call was entered %d times, want 1", n)
	}
}
