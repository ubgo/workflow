package backendtest_test

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var resetFaults = []fault{
	{"every reset starts the whole run over", []string{"reset/next-attempt-from-a-call"}, always(on{resetting: func(r *journal.ResetRequest) {
		if r.From != journal.FromBody {
			r.From = journal.FromStart
		}
	}})},
	{"a row does not count the declines", []string{"reset/counts-a-declined-body"}, row(func(r *backend.RunRow) { r.Declines = nil })},
	{"a pass is not told the declines", []string{"reset/counts-a-declined-body"}, always(on{claimed: func(c *backend.Claimed) { c.Begun.Declines = nil }})},
	{"a snapshot does not count the declines", []string{"reset/counts-a-declined-body"}, always(on{snapshot: func(s *journal.Snapshot) { s.Declines = nil }})},
	{"a reset keeps the operator's lease", []string{"reset/ends-the-lease-it-ran-under", "reset/next-attempt-from-a-call"}, func(b *memory.Backend) on {
		return on{reset: func(ctx context.Context, id workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
			_, err := b.Reset(ctx, id, l, req)
			if err == nil {
				_, err = b.AcquireForOperator(ctx, id)
			}
			return nil, err
		}}
	}},
	{"a reset does not compare the plan that was seen", []string{"reset/does-only-what-was-seen"}, always(on{resetting: func(r *journal.ResetRequest) { r.Seen = "" }})},
	{"a link does not say that its child went on", []string{"reset/child-alone-makes-its-old-word-old"}, always(on{view: func(v *journal.View) {
		for i := range v.Children {
			v.Children[i].WentOn = false
		}
	}})},
	{"a resume refused for a taken end says nothing", []string{"reset/child-alone-withdraws-its-end", "resume/failed-and-changed-only", "child/is-not-resumed-after-a-refund-above"}, always(on{forgives: "Resume"})},
}
