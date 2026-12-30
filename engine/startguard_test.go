package engine_test

import (
	"context"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A start guard that refuses outside starts (lib/guard's shape) leaves no
// row and no notice, and the children a run starts pass it: the engine marks
// them as the library's.
func TestStartGuardRefusesBeforeARunExists(t *testing.T) {
	var ns notices
	guardOutside := func(ctx context.Context, r workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
		if r.Flow != "sg-parent" && !workflow.StartOrigin(ctx).FromLibrary() {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, r)
	}
	r := newRig(t, engine.Observe(ns.observe), engine.InterceptStart(guardOutside))
	kid := workflow.Define("sg-child", func(ctx workflow.Ctx, v in) (out, error) { return out{N: 2}, nil })
	parent := workflow.Define("sg-parent", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "kid", kid, v) })
	r.worker(r.eng, defs(parent, kid))
	if _, err := kid.Start(r.ctx, r.eng, in{ID: "x"}); err != errBlocked {
		t.Fatalf("an outside start of the child: %v, want the refusal", err)
	}
	if p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "sg-child"}); err != nil || len(p.Runs) != 0 {
		t.Fatalf("a refused start left %d runs (%v)", len(p.Runs), err)
	}
	ns.mu.Lock()
	left := len(ns.got)
	ns.mu.Unlock()
	if left != 0 {
		t.Fatalf("a refused start made %d notices", left)
	}
	h, err := parent.Start(r.ctx, r.eng, in{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if o, err := h.Result(r.ctx); err != nil || o.N != 2 {
		t.Fatalf("the parent: %v %v; its child must pass a guard on outside starts", o, err)
	}
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: "sg-child"})
	if err != nil || len(p.Runs) != 1 || ns.count(p.Runs[0].ID, journal.RunCreated) != 1 {
		t.Fatalf("the child: %d runs (%v), want one with one created notice", len(p.Runs), err)
	}
}
