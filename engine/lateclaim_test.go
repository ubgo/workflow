package engine_test

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// lateClaim answers its first claim that took a run after the lease ran out,
// and the admission of that run once the pass was fenced for it. Until then no
// other claim finds the run.
type lateClaim struct {
	*memory.Backend
	late   func()       // the time the first claim takes
	took   atomic.Int32 // claims that took the run
	fenced atomic.Bool
}

func (b *lateClaim) Claim(ctx context.Context, r engine.ClaimRequest) ([]engine.Claimed, []journal.Change, error) {
	if b.took.Load() == 1 && !b.fenced.Load() {
		return nil, nil, nil
	}
	cs, ch, err := b.Backend.Claim(ctx, r)
	if len(cs) > 0 && b.took.Add(1) == 1 {
		b.late()
	}
	return cs, ch, err
}

func (b *lateClaim) Admit(ctx context.Context, a engine.Admission) (bool, []journal.Change, error) {
	ok, cs, err := b.Backend.Admit(ctx, a)
	if !b.fenced.Load() {
		within(waitMax, func() bool { return ctx.Err() != nil })
		b.fenced.Store(true)
	}
	return ok, cs, err
}

// A claim answered after its lease ran out begins no body once the pass is
// fenced: the run is another worker's by then.
func TestALateClaimBeginsNoBody(t *testing.T) {
	const lease = 30 * time.Second
	r := newFakeRig(t)
	be := &lateClaim{Backend: r.be, late: func() { r.fk.Advance(lease + time.Second) }}
	eng := engine.New(be, engine.Clock(r.fk), engine.Log(r.log), engine.Lease(lease))
	var bodies []int32 // the claim each body began under
	fl := workflow.Define("late", func(workflow.Ctx, in) (int, error) { bodies = append(bodies, be.took.Load()); return 1, nil })
	r.worker(eng, defs(fl))
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(bodies, []int32{2}) {
		t.Errorf("bodies began under the claims %v, want one, under the second", bodies)
	}
}
