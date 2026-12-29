package backendtest_test

import (
	"context"
	"errors"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

const everyRun = "changes/a-write-answers-every-run-it-changed"

// changes is a fault that alters what every write answers.
func changes(change func(cs []journal.Change) []journal.Change) func(*memory.Backend) on {
	return always(on{changes: change})
}

// deadWaits is a claim of the second node that ends no dead run unless ok.
func deadWaits(ok func(engine.ClaimRequest) bool) func(*memory.Backend) on {
	return func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r engine.ClaimRequest) ([]engine.Claimed, []journal.Change, error) {
			if r.Node == "n2" && !ok(r) {
				return nil, nil, nil
			}
			return b.Claim(ctx, r)
		}}
	}
}

// eachChange is a fault that alters each change.
func eachChange(change func(*journal.Change)) func(*memory.Backend) on {
	return changes(func(cs []journal.Change) []journal.Change {
		for i := range cs {
			change(&cs[i])
		}
		return cs
	})
}

var changeFaults = []fault{
	{"a write answers its own run only", []string{everyRun}, changes(func(cs []journal.Change) []journal.Change { return cs[:min(1, len(cs))] })},
	{"a write answers nothing", []string{everyRun, "changes/a-continue-names-both-generations"}, changes(func([]journal.Change) []journal.Change { return nil })},
	{"a change is told twice", []string{everyRun}, changes(func(cs []journal.Change) []journal.Change { return append(cs, cs...) })},
	{"a change does not say what the run was", []string{everyRun}, eachChange(func(c *journal.Change) { c.Was = "" })},
	{"a cancelled run is told as waiting", []string{everyRun}, eachChange(func(c *journal.Change) {
		if c.Status == journal.RunCancelled {
			c.Status = journal.RunWaiting
		}
	})},
	{"a continue names the new generation only", []string{"changes/a-continue-names-both-generations"}, eachChange(func(c *journal.Change) {
		if c.Next != "" {
			c.Instance = c.Next
		}
	})},
	{"a refused write says it changed the run", []string{"changes/a-refused-write-answers-none"}, func(b *memory.Backend) on {
		return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
			cs, err := b.Settle(ctx, l, s)
			if errors.Is(err, journal.ErrLeaseLost) {
				cs = []journal.Change{{Run: s.Run, Was: journal.RunRunning, Status: s.Status}}
			}
			return cs, err
		}}
	}},
}

// startFaults break what a parent is told of a child it starts, and the
// fields a claim, a prune and a schedule carry.
var startFaults = []fault{
	{"a late start makes a child", []string{"child/late-start-changes-nothing"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []engine.NewRun) ([]engine.Created, error) {
			cs, err := b.Create(ctx, runs...)
			if errors.Is(err, journal.ErrLeaseLost) {
				runs[0].Parent = nil
				return b.Create(ctx, runs...)
			}
			return cs, err
		}}
	}},
	{"a child with a dead worker is waited for", []string{"child/dead-workers-attempt-is-over"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []engine.NewRun) ([]engine.Created, error) {
			if r, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key}); err == nil && runs[0].Parent != nil && r.Status == journal.RunRunning {
				return []engine.Created{{ID: r.ID, Existing: true, Status: r.Status, Stopping: true}}, nil
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a dead run asked to cancel waits for a worker of its version", []string{"child/dead-and-cancelled-ends-at-any-claim"}, deadWaits(func(r engine.ClaimRequest) bool {
		_, ok := r.Flows["child"].Body(1)
		return ok
	})},
	{"a dead run asked to cancel waits for a free slot", []string{"child/dead-and-cancelled-ends-at-any-claim"}, deadWaits(func(r engine.ClaimRequest) bool { return r.Max > 0 })},
	{"a dead run asked to cancel waits for the end of a pause", []string{"child/dead-and-cancelled-ends-at-any-claim"}, func(b *memory.Backend) on {
		return deadWaits(func(engine.ClaimRequest) bool { ts, _ := b.Paused(context.Background()); return len(ts) == 0 })(b)
	}},
	{"an unknown compensation is taken as a refused one", []string{"child/unknown-compensation-needs-an-answer"}, func(b *memory.Backend) on {
		return on{put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
			for i := range recs {
				recs[i].Definite = recs[i].Definite || recs[i].Compensates != ""
			}
			return b.Put(ctx, id, l, recs...)
		}}
	}},
	{"an operator's word is not saved with the reset", []string{"child/unknown-compensation-needs-an-answer"}, always(on{resetting: func(r *journal.ResetRequest) { r.KeepCompensated = nil }})},
	{"a child started again keeps its old version", []string{"child/version-is-that-of-a-new-child"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []engine.NewRun) ([]engine.Created, error) {
			if r, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key}); err == nil && runs[0].Version == 0 {
				runs[0].Version = r.Pin
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a cancel only asks a dead worker", []string{"cancel/ends-a-dead-workers-run"}, func(b *memory.Backend) on {
		return on{cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			if status(ctx, b, id) == journal.RunRunning {
				return nil, nil
			}
			return b.Cancel(ctx, id)
		}}
	}},
	{"a child goes before its parent", []string{"prune/a-tree-goes-from-its-root", "prune/never-a-child-a-live-run-points-at"}, row(func(r *engine.RunRow) {
		if r.Parent != nil && r.Status.Ended() { // as a kept key reads once its run is gone
			r.Instance = ""
		}
	})},
	{"a made run's key is forgotten by its own age", []string{"prune/a-made-runs-key-outlives-its-maker"}, newRun(func(nr *engine.NewRun) { nr.MadeBy = "" })},
	{"a refused child is started", []string{"child/refused-start-is-a-failed-end"}, newRun(func(nr *engine.NewRun) { nr.Refused = nil })},
	{"a refused child is not a definite no", []string{"child/refused-start-is-a-failed-end"}, newRun(func(nr *engine.NewRun) {
		if nr.Refused != nil {
			nr.Refused = &journal.SavedError{Msg: "refused"}
		}
	})},
	{"a refusal ends a child that runs", []string{"child/refusal-of-a-started-child-is-ignored"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []engine.NewRun) ([]engine.Created, error) {
			if r, err := b.Get(ctx, workflow.RunRef{Flow: runs[0].Flow, Key: runs[0].Key}); err == nil && runs[0].Refused != nil {
				_, _ = b.Cancel(ctx, r.ID)
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a pruned child sends its parent nothing", []string{"child/run-is-gone-is-a-failed-end"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []engine.NewRun) ([]engine.Created, error) {
			if _, err := b.View(ctx, "r_0"); runs[0].Parent != nil && err != nil {
				runs[0].Parent = nil
			}
			return b.Create(ctx, runs...)
		}}
	}},
	{"a reset's kept children start again", []string{"child/every-pair-of-the-start-table"}, newRun(func(nr *engine.NewRun) { nr.KeepDone = false })},
	{"a lifted refusal starts the child", []string{"child/every-pair-of-the-start-table"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []engine.NewRun) ([]engine.Created, error) {
			cs, err := b.Create(ctx, runs...)
			if err == nil && runs[0].Refused == nil && cs[0].Unstarted && !cs[0].Pruned {
				cs[0].Unstarted = false
			}
			return cs, err
		}}
	}},
	{"a refused start ends the child only", []string{"child/refused-over-an-old-run-is-a-failed-attempt"}, changes(func(cs []journal.Change) []journal.Change { return cs[:min(1, len(cs))] })},
	{"a stopping child is said to be started", []string{"child/still-stopping-wakes-the-parent-to-ask-again"}, always(on{created: func(c *engine.Created) { c.Stopping = false }})},
	{"a claim ignores Manual", []string{"versions/manual-row-keeps-its-version"}, always(on{request: func(r *engine.ClaimRequest) { r.Manual = false }})},
	{"an older build brings back its defaults", []string{"versions/defaults-are-the-latest-builds"}, func(*memory.Backend) on {
		n := 0
		return on{request: func(r *engine.ClaimRequest) { // every claim is the newest
			n++
			for name, f := range r.Flows {
				f.Since = time.Unix(int64(n), 0)
				r.Flows[name] = f
			}
		}}
	}},
	{"a kept key is never forgotten", []string{"prune/a-kept-key-is-forgotten-in-time"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, r engine.PruneRequest) (int, error) {
			r.KeysBefore = time.Time{}
			return b.Prune(ctx, r)
		}}
	}},
	{"a kept key is forgotten at once", []string{"prune/a-kept-key-is-forgotten-in-time"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, r engine.PruneRequest) (int, error) {
			r.KeysBefore = r.Before
			return b.Prune(ctx, r)
		}}
	}},
	{"an operator cannot make a schedule", []string{"schedules/an-operator-makes-one"}, func(b *memory.Backend) on {
		return on{putSchedule: func(ctx context.Context, row engine.ScheduleRow, op bool) error {
			if rows, _ := b.ListSchedules(ctx); op && len(rows) == 0 {
				return journal.ErrNotFound
			}
			return b.PutSchedule(ctx, row, op)
		}}
	}},
	{"a replaced schedule forgets the tick it owes", []string{"schedules/a-due-row-keeps-its-time"}, func(b *memory.Backend) on {
		return on{putSchedule: func(ctx context.Context, row engine.ScheduleRow, op bool) error {
			_ = b.DeleteSchedule(ctx, row.Def.Flow, row.Def.Name)
			return b.PutSchedule(ctx, row, op)
		}}
	}},
}
