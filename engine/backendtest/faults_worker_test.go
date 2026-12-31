package backendtest_test

import (
	"context"
	"strings"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var workerFaults = []fault{
	{"a second worker of an engine finds no run", []string{"worker/stops-claiming-and-is-taken-back"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			if strings.HasSuffix(r.Node, "/2") {
				return nil, nil, nil
			}
			return b.Claim(ctx, r)
		}}
	}},
}
