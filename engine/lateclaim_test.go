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

// lateClaim answers its first claim that took a run after the lease ran out.
type lateClaim struct {
	*memory.Backend
	by atomic.Int64
}

func (b *lateClaim) Claim(ctx context.Context, r engine.ClaimRequest) ([]engine.Claimed, []journal.Change, error) {
	cs, ch, err := b.Backend.Claim(ctx, r)
	if len(cs) > 0 {
		time.Sleep(time.Duration(b.by.Swap(0)))
	}
	return cs, ch, err
}

// A claim answered after its lease ran out begins no body: the run is another
// worker's by then.
func TestALateClaimBeginsNoBody(t *testing.T) {
	var late atomic.Int32
	for range 40 {
		r := newRig(t)
		be := &lateClaim{Backend: r.be}
		be.by.Store(int64(60 * time.Millisecond))
		eng := engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Lease(50*time.Millisecond))
		fl := workflow.Define("late", func(ctx workflow.Ctx, _ in) (int, error) {
			if ctx.Err() != nil {
				late.Add(1)
			}
			return 1, nil
		})
		r.worker(eng, defs(fl))
		h, err := fl.Start(r.ctx, eng, in{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Result(r.ctx); err != nil {
			t.Fatal(err)
		}
	}
	// The lease may also run out just after the check; that is rare.
	if n := late.Load(); n > 4 {
		t.Errorf("%d of 40 bodies began on a ctx that was over", n)
	}
}
