package backendtest_test

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

var versionFaults = []fault{
	{"a version change is ignored", []string{"versions/change-is-compare-and-set"}, always(on{op: func(op *backend.FlowVersionOp) { op.Change = false }})},
	{"a version change is made on any revision", []string{"versions/change-is-compare-and-set"}, func(b *memory.Backend) on {
		return on{op: func(op *backend.FlowVersionOp) {
			v, _ := b.FlowVersion(context.Background(), backend.FlowVersionOp{Flow: op.Flow})
			op.Rev = v.Rev
		}}
	}},
	{"a version change is not logged", []string{"versions/change-is-compare-and-set"}, always(on{versions: func(v *backend.FlowVersions) { v.Log = nil }})},
	{"a flow with no live node has no current version", []string{"versions/fleet-with-no-live-node-keeps-the-current"}, always(on{versions: func(v *backend.FlowVersions) {
		if v.Mode == "fleet" && len(v.Nodes) == 0 {
			v.Current = 0
		}
	}})},
	{"Live lists nothing", []string{"versions/live-lists-the-counted-runs"}, always(on{
		live: func(context.Context, string, int, int) ([]workflow.RunID, error) { return nil, nil }})},
	{"Live has no bound", []string{"versions/live-lists-the-counted-runs"}, func(b *memory.Backend) on {
		return on{live: func(ctx context.Context, flow string, pin, _ int) ([]workflow.RunID, error) {
			return b.Live(ctx, flow, pin, 1000)
		}}
	}},
	{"Done lists the first ended first", []string{"versions/done-lists-the-last-ended-first"}, always(on{done: slices.Reverse[[]workflow.RunID]})},
	{"a failed run is not counted apart", []string{"versions/live-lists-the-counted-runs"}, always(on{count: func(c *backend.VersionCount) { c.Failed = 0 }})},
	{"a changed run is not counted apart", []string{"versions/live-lists-the-counted-runs"}, always(on{count: func(c *backend.VersionCount) { c.Changed = 0 }})},
	{"an ended run counts as live", []string{"versions/counts-live-runs"}, func(b *memory.Backend) on {
		return on{count: func(c *backend.VersionCount) {
			p, _ := b.Query(context.Background(), backend.RunQuery{Flow: c.Flow})
			c.Runs = 0
			for _, r := range p.Runs {
				if r.Pin == c.Pin {
					c.Runs++
				}
			}
		}}
	}},
	{"a version count does not say what is due", []string{"versions/counts-live-runs"}, always(on{count: func(c *backend.VersionCount) { c.OldestDue = time.Time{} }})},
	{"Move writes nothing", []string{"limits/a-refusal-leaves-a-moved-run-alone", "move/pins-a-live-run", "limits/moved-run-waits-for-no-old-key"}, always(on{
		move: func(context.Context, workflow.RunID, int) error { return nil }})},
	{"MoveMatching writes nothing", []string{"move/matching-runs-up-to-n"}, always(on{
		moveAll: func(context.Context, backend.MoveFilter, int, int) (int, error) { return 0, nil }})},
	{"MoveMatching has no bound", []string{"move/matching-runs-up-to-n"}, func(b *memory.Backend) on {
		return on{moveAll: func(ctx context.Context, f backend.MoveFilter, version, _ int) (int, error) {
			return b.MoveMatching(ctx, f, version, 1000)
		}}
	}},
	{"MoveMatching moves runs with records too", []string{"move/matching-runs-up-to-n"}, func(b *memory.Backend) on {
		return on{moveAll: func(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
			f.NoRecords = false
			return b.MoveMatching(ctx, f, version, n)
		}}
	}},
}
