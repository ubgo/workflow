package backendtest_test

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// eachStretch changes every stretch of a history.
func eachStretch(change func(v *journal.View, s *journal.Stretch)) func(*memory.Backend) on {
	return always(on{view: func(v *journal.View) {
		for i := range v.Past {
			change(v, &v.Past[i])
		}
	}})
}

// oldPrune is a fault that changes what a prune is asked, or answers.
func oldPrune(ask func(*backend.PruneRequest), answer func(int) int) func(*memory.Backend) on {
	return func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, req backend.PruneRequest) (int, error) {
			ask(&req)
			n, err := b.Prune(ctx, req)
			return answer(n), err
		}}
	}
}

// afterPrune is a fault that changes every view from the first prune on.
func afterPrune(change func(*journal.View)) func(*memory.Backend) on {
	return func(b *memory.Backend) on {
		pruned := false
		return on{
			prune: func(ctx context.Context, req backend.PruneRequest) (int, error) {
				pruned = true
				return b.Prune(ctx, req)
			},
			view: func(v *journal.View) {
				if pruned {
					change(v)
				}
			},
		}
	}
}

func fixed(n int) int { return n }

var oldgenFaults = []fault{
	{"no old generation is pruned", []string{"oldgens/a-live-run-keeps-a-line", "oldgens/a-line-for-each-attempt", "oldgens/a-running-pass-notices-nothing", "oldgens/lets-its-children-go"},
		oldPrune(func(r *backend.PruneRequest) { r.Before = time.Time{} }, fixed)},
	{"a line does not say what stood", []string{"oldgens/a-live-run-keeps-a-line", "oldgens/a-line-for-each-attempt", "oldgens/not-while-a-run-below-is-not-final"}, eachStretch(func(_ *journal.View, s *journal.Stretch) {
		if s.Pruned != nil {
			s.Pruned.Stood = false
		}
	})},
	{"a line does not say that signals went", []string{"oldgens/a-live-run-keeps-a-line"}, eachStretch(func(_ *journal.View, s *journal.Stretch) {
		if s.Pruned != nil {
			s.Pruned.Took = false
		}
	})},
	{"a generation leaves one line", []string{"oldgens/a-line-for-each-attempt"}, always(on{view: func(v *journal.View) {
		v.Past = slices.CompactFunc(v.Past, func(a, b journal.Stretch) bool { return a.Generation == b.Generation })
	}})},
	{"a prune ends the lease of the pass", []string{"oldgens/a-running-pass-notices-nothing"}, func(b *memory.Backend) on {
		pruned := false
		return on{prune: func(ctx context.Context, req backend.PruneRequest) (int, error) {
			pruned = true
			return b.Prune(ctx, req)
		},
			put: func(ctx context.Context, id workflow.RunID, l journal.Lease, recs []journal.Record) error {
				if pruned {
					return journal.ErrLeaseLost
				}
				return b.Put(ctx, id, l, recs...)
			}}
	}},
	{"a generation goes before the cut-off", []string{"oldgens/not-before-the-cut-off"}, oldPrune(func(r *backend.PruneRequest) { r.Before = r.Before.Add(time.Hour) }, fixed)},
	{"a stopped run loses its generations", []string{"oldgens/not-of-a-run-that-stopped"}, eachStretch(func(v *journal.View, s *journal.Stretch) {
		if v.Status == journal.RunFailed || v.Status == journal.RunChanged {
			s.Records, s.Pruned = nil, &journal.PrunedStretch{}
		}
	})},
	{"a generation goes while its child is live", []string{"oldgens/not-while-a-run-below-is-not-final"}, eachStretch(func(_ *journal.View, s *journal.Stretch) {
		if len(s.Children) > 0 {
			s.Children, s.Records, s.Pruned = nil, nil, &journal.PrunedStretch{Stood: true, Children: 1}
		}
	})},
	{"a child let go is never held again", []string{"oldgens/a-child-asked-for-again-is-held-again"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, req backend.PruneRequest) (int, error) {
			n, err := b.Prune(ctx, req)
			kids, _ := b.Query(ctx, backend.RunQuery{Flow: "child", EndedBefore: req.Before})
			for _, r := range kids.Runs {
				if r.Attempt > 1 { // started again since it was let go: it would go with this prune
					n++
				}
			}
			return n, err
		}}
	}},
	{"a prune loses the whole history", []string{"oldgens/a-child-asked-for-again-is-held-again", "oldgens/what-it-called-stays-as-it-is"},
		afterPrune(func(v *journal.View) { v.Past = nil })},
	{"a prune of old generations has no bound", []string{"oldgens/up-to-n-runs-and-not-counted"}, oldPrune(func(r *backend.PruneRequest) { r.N = 1000 }, fixed)},
	{"a delivery id is never forgotten", []string{"oldgens/a-delivery-id-goes-with-its-generation"}, func(b *memory.Backend) on {
		seen := map[string]bool{}
		return on{deliver: func(ctx context.Context, id workflow.RunID, sig journal.Record) ([]journal.Change, error) {
			if seen[sig.DeliveryID] {
				return nil, nil
			}
			seen[sig.DeliveryID] = true
			return b.Deliver(ctx, id, sig)
		}}
	}},
	{"a prune counts generations", []string{"oldgens/up-to-n-runs-and-not-counted"}, oldPrune(func(*backend.PruneRequest) {}, func(n int) int { return n + 1 })},
}
