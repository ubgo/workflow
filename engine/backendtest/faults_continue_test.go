package backendtest_test

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var continueFaults = []fault{
	{"a continue is a plain requeue", []string{"continue/starts-the-next-generation", "continue/late-child-end-is-history", "view/whole-run"},
		settled(func(s *journal.Settlement) { s.Continue = nil })},
	{"ContinueFrom is ignored", []string{"continue/moves-only-to-a-body-that-opted-in"}, served(func(v *backend.ServedVersion) { v.ContinueFrom = 0 })},
	{"every body opted in to continued runs", []string{"continue/moves-only-to-a-body-that-opted-in"}, served(func(v *backend.ServedVersion) { v.ContinueFrom = 1 })},
	{"a dead node is asked about continued runs", []string{"continue/moves-only-to-a-body-that-opted-in"},
		always(on{request: func(r *backend.ClaimRequest) { r.LiveWithin = time.Hour }})},
	{"a continued run moves to an older version", []string{"continue/moves-only-to-a-body-that-opted-in"}, func(b *memory.Backend) on {
		return on{settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
			cs, err := b.Settle(ctx, l, s)
			if err != nil || s.Continue == nil {
				return cs, err
			}
			r, _ := b.Get(ctx, workflow.RunRef{ID: s.Run})
			if v, _ := b.FlowVersion(ctx, backend.FlowVersionOp{Flow: r.Flow}); v.Current < r.Pin {
				err = b.Move(ctx, s.Run, v.Current)
			}
			return cs, err
		}}
	}},
}
