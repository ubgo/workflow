package backendtest_test

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

const acceptsCase = "versions/keeps-what-a-body-accepts"

// eachBody changes every body the flow row lists.
func eachBody(change func(*backend.ServedVersion)) on {
	return on{versions: func(v *backend.FlowVersions) {
		for _, n := range v.Nodes {
			for i := range n.Bodies[v.Flow] {
				change(&n.Bodies[v.Flow][i])
			}
		}
	}}
}

var versionFaults = []fault{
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
	{"a dead worker's run is due since its pass was", []string{"versions/a-dead-workers-run-is-due-since-its-lease-ended"}, func(b *memory.Backend) on {
		return on{count: func(c *backend.VersionCount) {
			if p, _ := b.Query(context.Background(), backend.RunQuery{Flow: c.Flow}); len(p.Runs) > 0 && !c.OldestDue.IsZero() {
				c.OldestDue = p.Runs[0].DueAt
			}
		}}
	}},
	{"a version count does not say what is due", []string{"versions/counts-live-runs"}, always(on{count: func(c *backend.VersionCount) { c.OldestDue = time.Time{} }})},
	{"Live lists nothing", []string{"versions/live-lists-the-counted-runs"}, always(on{
		live: func(context.Context, string, int, int) ([]workflow.RunID, error) { return nil, nil }})},
	{"Live has no bound", []string{"versions/live-lists-the-counted-runs"}, func(b *memory.Backend) on {
		return on{live: func(ctx context.Context, flow string, pin, _ int) ([]workflow.RunID, error) {
			return b.Live(ctx, flow, pin, 1000)
		}}
	}},
	{"a failed run is not counted apart", []string{"versions/live-lists-the-counted-runs"}, always(on{count: func(c *backend.VersionCount) { c.Failed = 0 }})},
	{"a changed run is not counted apart", []string{"versions/live-lists-the-counted-runs"}, always(on{count: func(c *backend.VersionCount) { c.Changed = 0 }})},
	{"Done lists the first ended first", []string{"versions/done-lists-the-last-ended-first"}, always(on{done: slices.Reverse[[]workflow.RunID]})},
	{"a version change is ignored", []string{"versions/change-is-compare-and-set"}, always(on{op: func(op *backend.FlowVersionOp) { op.Change = false }})},
	{"a version change is made on any revision", []string{"versions/change-is-compare-and-set"}, func(b *memory.Backend) on {
		return on{op: func(op *backend.FlowVersionOp) {
			v, _ := b.FlowVersion(context.Background(), backend.FlowVersionOp{Flow: op.Flow})
			op.Rev = v.Rev
		}}
	}},
	{"a refused version change makes the flow", []string{"versions/a-refused-change-makes-no-flow"}, func(b *memory.Backend) on {
		return on{op: func(op *backend.FlowVersionOp) {
			if op.Change && op.Rev != 0 {
				_, _ = b.FlowVersion(context.Background(), backend.FlowVersionOp{Flow: op.Flow, Change: true, Mode: backend.ModeFleet})
			}
		}}
	}},
	{"a version change is not logged", []string{"versions/change-is-compare-and-set"}, always(on{versions: func(v *backend.FlowVersions) { v.Log = nil }})},
	{"a claim raises the current version to its own", []string{"versions/fleet-version-every-node-runs", "versions/fleet-follows-the-live-nodes"}, func(*memory.Backend) on {
		newest := 0
		return on{
			request: func(r *backend.ClaimRequest) {
				for _, f := range r.Flows {
					for _, v := range f.Versions {
						newest = max(newest, v.Version)
					}
				}
			},
			versions: func(v *backend.FlowVersions) { v.Current = newest },
		}
	}},
	{"a flow with no live node has no current version", []string{"versions/fleet-with-no-live-node-keeps-the-current"}, always(on{versions: func(v *backend.FlowVersions) {
		if v.Mode == "fleet" && len(v.Nodes) == 0 {
			v.Current = 0
		}
	}})},
	{"the signals a body accepts are lost", []string{acceptsCase}, always(eachBody(func(v *backend.ServedVersion) { v.Accepts = nil }))},
	{"a body that says nothing accepts nothing", []string{acceptsCase}, always(eachBody(func(v *backend.ServedVersion) {
		if v.Accepts == nil {
			v.Accepts = []string{}
		}
	}))},
	{"a claim ignores Manual", []string{"versions/manual-row-keeps-its-version"}, always(on{request: func(r *backend.ClaimRequest) { r.Manual = false }})},
	{"an older build brings back its defaults", []string{"versions/defaults-are-the-latest-builds"}, func(*memory.Backend) on {
		n := 0
		return on{request: func(r *backend.ClaimRequest) { // every claim is the newest
			n++
			for name, f := range r.Flows {
				f.Since = time.Unix(int64(n), 0)
				r.Flows[name] = f
			}
		}}
	}},
	{"MoveMatching writes nothing", []string{"move/matching-runs-up-to-n"}, always(on{
		moveAll: func(context.Context, backend.MoveFilter, int, int) (int, error) { return 0, nil }})},
	{"MoveMatching has no bound", []string{"move/matching-runs-up-to-n"}, func(b *memory.Backend) on {
		return on{moveAll: func(ctx context.Context, f backend.MoveFilter, version, _ int) (int, error) {
			return b.MoveMatching(ctx, f, version, 1000)
		}}
	}},
	{"MoveMatching moves runs with records too", []string{"move/matching-runs-up-to-n", "move/no-records-leaves-what-is-bound-to-its-version"}, func(b *memory.Backend) on {
		return on{moveAll: func(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
			f.NoRecords = false
			return b.MoveMatching(ctx, f, version, n)
		}}
	}},
}
