package engine_test

import (
	"context"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
)

// A child has the priority of its parent, at any depth, whichever call starts it: a parent
// that waits for a child of a lower one would wait behind all others. Its labels are the
// parent's too, and its source is not. An interceptor sees the priority and may change it.
func TestAChildHasThePriorityOfItsParent(t *testing.T) {
	leaf := workflow.Define("prio-leaf", func(workflow.Ctx, in) (out, error) { return out{N: 1}, nil })
	kid := workflow.Define("prio-kid", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "leaf", leaf, v) })
	for name, start := range startWays {
		for _, change := range []bool{false, true} {
			r := newRig(t)
			other := engine.InterceptStart(func(ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
				if req.Flow == "prio-parent" {
					req.Source = "desk"
				}
				if change && req.Flow == leaf.Name() && req.Priority == 9 {
					req.Priority = 3
				}
				return next(ctx, req)
			})
			eng := r.engine(other)
			parent := workflow.Define("prio-parent", func(ctx workflow.Ctx, _ in) (tally, error) { return start(ctx, kid) })
			r.worker(eng, defs(parent, kid, leaf))
			h, err := parent.Start(r.ctx, eng, in{ID: "p"}, workflow.Priority(9), workflow.Labels(map[string]string{"shop": "eu"}))
			if err != nil {
				t.Fatal(err)
			}
			if o, err := h.Result(r.ctx); err != nil || o.N != 2 {
				t.Fatalf("%s: %+v, %v; want two children done", name, o, err)
			}
			want := map[string]int{kid.Name(): 9, leaf.Name(): 9}
			if change {
				want[leaf.Name()] = 3
			}
			for flow, p := range want {
				page, err := eng.Query(r.ctx, backend.RunQuery{Flow: flow})
				if err != nil || len(page.Runs) != 2 {
					t.Fatalf("%s: %d runs of %s, %v; want 2", name, len(page.Runs), flow, err)
				}
				for _, row := range page.Runs {
					if row.Priority != p || row.Labels["shop"] != "eu" || row.Source != "" {
						t.Errorf("%s, changed %v: %s has priority %d, labels %v and source %q; want %d, the parent's labels and no source",
							name, change, flow, row.Priority, row.Labels, row.Source, p)
					}
				}
			}
		}
	}
}
