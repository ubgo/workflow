package backendtest_test

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// deadWaits is a claim of the second node that ends no dead run unless ok.
func deadWaits(ok func(backend.ClaimRequest) bool) func(*memory.Backend) on {
	return func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			if r.Node == "n2" && !ok(r) {
				return nil, nil, nil
			}
			return b.Claim(ctx, r)
		}}
	}
}

var childAgainFaults = []fault{
	{"a call made again finds its child as it ended", []string{"child/started-again-by-its-call"}, newRun(func(r *backend.NewRun) { r.KeepDone = true })},
	{"a row does not say who called the run", []string{"child/started-again-by-its-call"}, row(func(r *backend.RunRow) { r.Parent = nil })},
	{"KeepDone is ignored", []string{"child/kept-done-delivers-its-end", "child/a-kept-run-below-is-not-asked"}, newRun(func(r *backend.NewRun) { r.KeepDone = false })},
	{"a running child is said to be queued", []string{"child/still-running-is-not-taken-over"}, always(on{created: func(c *backend.Created) {
		if c.Status == journal.RunRunning {
			c.Status = journal.RunQueued
		}
	}})},
	{"DropSignals is ignored", []string{"child/signals-taken-are-offered-again"}, newRun(func(r *backend.NewRun) { r.DropSignals = false })},
	{"a child started again loses the signals it took", []string{"child/signals-taken-are-offered-again"}, newRun(func(r *backend.NewRun) { r.DropSignals = true })},
	{"a child started again draws its side of a ramp anew", []string{"child/started-again-keeps-its-side-of-a-ramp"}, func(*memory.Backend) on {
		n := 0
		return on{newRun: func(r *backend.NewRun) {
			if r.Parent != nil && r.Version == 0 {
				r.Version, n = 1+n%2, n+1
			}
		}}
	}},
	{"a dead run asked to cancel waits for a worker of its version", []string{"child/dead-and-cancelled-ends-at-any-claim"}, deadWaits(func(r backend.ClaimRequest) bool {
		_, ok := r.Flows["child"].Body(1)
		return ok
	})},
	{"a dead run asked to cancel waits for a free slot", []string{"child/dead-and-cancelled-ends-at-any-claim"}, deadWaits(func(r backend.ClaimRequest) bool { return r.Max > 0 })},
	{"a dead run asked to cancel waits for the end of a pause", []string{"child/dead-and-cancelled-ends-at-any-claim"}, func(b *memory.Backend) on {
		return deadWaits(func(backend.ClaimRequest) bool { ts, _ := b.Paused(context.Background()); return len(ts) == 0 })(b)
	}},
	{"an unknown compensation is taken as a refused one", []string{"child/goes-no-further-after-a-refund"}, func(b *memory.Backend) on {
		return on{put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
			for i := range recs {
				recs[i].Definite = recs[i].Definite || recs[i].Compensates != ""
			}
			return b.Put(ctx, id, l, recs...)
		}}
	}},
	{"a pruned run is not said to be pruned", []string{"child/pruned-starts-nothing", "child/run-is-gone-is-a-failed-end", "prune/ended-runs-and-kept-keys"},
		always(on{created: func(c *backend.Created) { c.Pruned = false }})},
	{"a new child that waits for the old one is answered as made", []string{"child/a-new-one-waits-for-the-old-one"}, always(on{created: func(c *backend.Created) {
		if c.ID == "" {
			c.Stopping = false
		}
	}})},
	{"a new child that waits for the old one names a run", []string{"child/a-new-one-waits-for-the-old-one"}, always(on{created: func(c *backend.Created) {
		if c.ID == "" && c.Stopping {
			c.ID = "r_none"
		}
	}})},
	{"a yes to a second charge is forgotten", []string{"child/a-new-one-asks-what-stands-of-the-old-one"}, always(on{view: func(v *journal.View) { v.Accepted = nil }})},
}
