package backendtest_test

import (
	"context"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var groupFaults = []fault{
	{"a group's Done comes twice", []string{"group/racing-ends-done-once", "group/report-each"}, always(on{snapshot: func(s *journal.Snapshot) {
		for _, r := range s.Records {
			if r.Kind == journal.KindSignal && strings.HasPrefix(r.ID, "~group/") {
				r.Key, r.Seq = r.Key+"x", r.Seq+1
				s.Records = append(s.Records, r)
				return
			}
		}
	}})},
	{"a failed child is never reset alone", []string{"group/take-back-before-done"}, func(b *memory.Backend) on {
		return on{reset: func(ctx context.Context, id workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
			if r, _ := b.Get(ctx, workflow.RunRef{ID: id}); r.Parent != nil {
				return nil, journal.ErrMisuse
			}
			return b.Reset(ctx, id, l, req)
		}}
	}},
	{"a reset refused for a taken end says nothing", []string{"group/take-back-after-done-refused", "reset/child-alone-withdraws-its-end"},
		always(on{forgives: "Reset"})},
}
