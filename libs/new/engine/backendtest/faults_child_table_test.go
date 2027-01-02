package backendtest_test

import (
	"context"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var childTableFaults = []fault{
	{"a reset's kept children start again", []string{"child/every-pair-of-the-start-table"}, newRun(func(nr *backend.NewRun) { nr.KeepDone = false })},
	{"a lifted refusal starts the child", []string{"child/every-pair-of-the-start-table"}, func(b *memory.Backend) on {
		return on{create: func(ctx context.Context, runs []backend.NewRun) ([]backend.Created, error) {
			cs, err := b.Create(ctx, runs...)
			if err == nil && runs[0].Refused == nil && cs[0].Unstarted && !cs[0].Pruned {
				cs[0].Unstarted = false
			}
			return cs, err
		}}
	}},
	{"a refused start ends the child only", []string{"child/refused-over-an-old-run-is-a-failed-attempt"}, changes(func(cs []journal.Change) []journal.Change { return cs[:min(1, len(cs))] })},
}
