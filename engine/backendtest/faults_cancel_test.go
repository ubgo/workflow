package backendtest_test

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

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
		return on{cancel: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
			if status(ctx, b, id) == journal.RunRunning {
				return nil, nil
			}
			return b.Cancel(ctx, id)
		}}
	}},
}
