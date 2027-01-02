package backendtest_test

import (
	"context"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var inlineFaults = []fault{
	{"an inline pass has a lease that ends", []string{"inline/after-a-dead-worker-it-is-alone", "inline/after-a-lost-operator-it-is-alone"}, func(b *memory.Backend) on {
		return on{begun: func(ctx context.Context, req journal.BeginRequest, l journal.Lease) {
			if !req.Operator {
				_, _ = b.Renew(ctx, req.Run, l, time.Minute)
			}
		}}
	}},
	{"an inline operator holds nothing", []string{"inline/its-operator-holds-the-run"}, func(b *memory.Backend) on {
		return on{begun: func(ctx context.Context, req journal.BeginRequest, l journal.Lease) {
			if req.Operator {
				_, _ = b.Settle(ctx, l, journal.Settlement{Run: req.Run, Abandon: true})
			}
		}}
	}},
}
