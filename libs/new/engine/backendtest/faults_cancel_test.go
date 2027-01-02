package backendtest_test

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// resumes is a fault that says yes to the resume of a run with the status, and does
// nothing.
func resumes(s workflow.RunStatus) func(*memory.Backend) on {
	return func(b *memory.Backend) on {
		return on{resume: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			if status(ctx, b, id) == s {
				return nil, nil
			}
			return b.Resume(ctx, id)
		}}
	}
}

var cancelFaults = []fault{
	{"a cancel request is said to end the run", []string{"cancel/running-is-a-request"}, func(b *memory.Backend) on {
		return on{cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			cs, err := b.Cancel(ctx, id)
			if err == nil && len(cs) == 0 {
				cs = []journal.Change{{Run: id, Was: journal.RunRunning, Status: journal.RunCancelled}}
			}
			return cs, err
		}}
	}},
	{"no cancel is said to end a run", []string{"cancel/idle-runs-end-at-once"}, func(b *memory.Backend) on {
		return on{cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			_, err := b.Cancel(ctx, id)
			return nil, err
		}}
	}},
	{"a running run's cancel is forgotten", []string{"cancel/claim-after-lost-lease-settles-cancelled", "cancel/running-is-a-request"}, func(b *memory.Backend) on {
		return on{cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			if status(ctx, b, id) == journal.RunRunning {
				return nil, nil
			}
			return b.Cancel(ctx, id)
		}}
	}},
	{"a cancel only asks a dead worker", []string{"cancel/ends-a-dead-workers-run"}, func(b *memory.Backend) on {
		held := map[workflow.RunID]journal.Lease{}
		return on{
			claimed: func(c *backend.Claimed) { held[c.Row.ID] = c.Lease },
			cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
				if status(ctx, b, id) == journal.RunRunning { // the worker lives, as far as Cancel can tell
					if _, err := b.Renew(ctx, id, held[id], time.Minute); err != nil {
						return nil, err
					}
				}
				return b.Cancel(ctx, id)
			},
		}
	}},
	{"a resume starts a new attempt", []string{"resume/failed-and-changed-only"}, func(b *memory.Backend) on {
		again := map[workflow.RunID]bool{}
		return on{
			resume: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
				cs, err := b.Resume(ctx, id)
				again[id] = err == nil
				return cs, err
			},
			row: func(r *backend.RunRow) {
				if again[r.ID] {
					r.Attempt++
				}
			},
		}
	}},
	{"a waiting run may be resumed", []string{"resume/failed-and-changed-only"}, resumes(journal.RunWaiting)},
	{"a running run may be resumed", []string{"resume/failed-and-changed-only"}, resumes(journal.RunRunning)},
}
