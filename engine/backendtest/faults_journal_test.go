package backendtest_test

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var journalFaults = []fault{
	{"a stale put says nothing", []string{"journal/put-fenced-by-lease", "claim/stale-lease-writes-nothing"}, always(on{forgives: "Put"})},
	{"records are put one by one", []string{"journal/put-all-or-none"}, func(b *memory.Backend) on {
		return on{put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
			for _, r := range recs {
				if err := b.Put(ctx, id, l, r); err != nil {
					return err
				}
			}
			return nil
		}}
	}},
	{"a signal has no arrival time", []string{"journal/records-in-order-inputs-apart"}, snapshot(func(s *journal.Snapshot) {
		for i := range s.Records {
			s.Records[i].At = time.Time{}
		}
	})},
	{"records read in no order", []string{"journal/records-in-order-inputs-apart"}, snapshot(func(s *journal.Snapshot) { slices.Reverse(s.Records) })},
	{"a record's input is lost", []string{"journal/records-in-order-inputs-apart"}, always(on{nothing: "Input"})},
	{"a repeated delivery is kept", []string{"journal/deliver-repeat-dropped", "create/first-signal-is-kept", "oldgens/a-delivery-id-goes-with-its-generation"}, always(on{signal: func(r *journal.Record) { r.DeliveryID = "" }})},
	{"a signal wakes a stopped run", []string{"journal/signal-to-a-stopped-run"}, func(b *memory.Backend) on {
		return on{deliver: func(ctx context.Context, id workflow.RunID, sig journal.Record) ([]journal.Change, error) {
			_, err := b.Deliver(ctx, id, sig)
			if s := status(ctx, b, id); err == nil && (s == journal.RunFailed || s == journal.RunChanged) {
				return b.Resume(ctx, id)
			}
			return nil, err
		}}
	}},
	{"a signal to an ended run is dropped in silence", []string{"journal/deliver-to-ended-run"}, always(on{forgives: "Deliver"})},
	{"a view has no history", []string{"view/whole-run", "reset/next-attempt-from-a-call"}, always(on{view: func(v *journal.View) { v.Past = nil }})},
	{"nobody is told that a history is long", []string{"view/a-long-history-is-said-once"}, always(on{view: func(v *journal.View) { v.Page = nil }})},
	{"every write says that the history is long", []string{"view/a-long-history-is-said-once"}, always(on{view: func(v *journal.View) {
		for range len(v.Records) {
			v.Page = append(v.Page, journal.Record{Output: []byte("the history is getting long")})
		}
	}})},
}
