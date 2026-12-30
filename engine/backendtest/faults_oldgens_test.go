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

func as(n int) int { return n }

var oldgenFaults = []fault{
	{"no old generation is pruned", []string{"oldgens/a-live-run-keeps-a-line", "oldgens/a-line-for-each-attempt", "oldgens/a-running-pass-notices-nothing", "oldgens/lets-its-children-go"},
		oldPrune(func(r *backend.PruneRequest) { r.Before = time.Time{} }, as)},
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
	{"a line does not say that something was given back", []string{"oldgens/a-line-says-what-was-given-back"}, eachStretch(func(_ *journal.View, s *journal.Stretch) {
		if s.Pruned != nil {
			s.Pruned.GaveBack = false
		}
	})},
	{"a line says of every effect that it was given back", []string{"oldgens/a-line-says-what-was-given-back", "oldgens/a-live-run-keeps-a-line", "oldgens/a-line-for-each-attempt"}, eachStretch(func(_ *journal.View, s *journal.Stretch) {
		if s.Pruned != nil && s.Pruned.Stood {
			s.Pruned.GaveBack = true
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
	{"a generation goes before the cut-off", []string{"oldgens/not-before-the-cut-off"}, oldPrune(func(r *backend.PruneRequest) { r.Before = r.Before.Add(time.Hour) }, as)},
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
	{"a view does not say that the run was let go", []string{"oldgens/what-it-called-stays-as-it-is"}, always(on{view: func(v *journal.View) { v.LetGo = false }})},
	{"a run let go starts again on its own", []string{"oldgens/what-it-called-stays-as-it-is"}, always(on{forgives: "Reset"})},
	{"a child let go is never held again", []string{"oldgens/a-child-asked-for-again-is-held-again"}, row(func(r *backend.RunRow) {
		if r.Parent != nil && r.Attempt == 2 && r.Status.Ended() {
			r.Attempt = 0
		}
	})},
	{"a child whose call failed is gone", []string{"oldgens/a-failed-call-still-names-its-child"}, row(func(r *backend.RunRow) {
		if r.Flow == "child" && r.Status.Ended() {
			r.Instance = ""
		}
	})},
	{"an attempt stays whole for good", []string{"oldgens/every-attempt-whatever-came-between"}, eachStretch(func(_ *journal.View, s *journal.Stretch) {
		if s.Generation == 2 && s.Attempt == 1 {
			s.Pruned = nil
		}
	})},
	{"a late end leaves a line of its own", []string{"oldgens/a-late-end-goes-with-its-generation"}, always(on{view: func(v *journal.View) {
		if len(v.Past) > 0 {
			v.Past = append(v.Past, v.Past[len(v.Past)-1])
		}
	}})},
	{"a prune takes the answer an older attempt needs", []string{"oldgens/not-while-an-older-attempt-needs-it"}, func(b *memory.Backend) on {
		pruned := false
		return on{prune: func(ctx context.Context, req backend.PruneRequest) (int, error) {
			pruned = true
			return b.Prune(ctx, req)
		},
			view: func(v *journal.View) {
				if pruned {
					v.Past = slices.DeleteFunc(v.Past, func(s journal.Stretch) bool { return s.Attempt == 2 })
				}
			}}
	}},
	{"a prune of old generations has no bound", []string{"oldgens/up-to-n-runs-and-not-counted"}, oldPrune(func(r *backend.PruneRequest) { r.N = 1000 }, as)},
	{"a prune counts generations", []string{"oldgens/up-to-n-runs-and-not-counted"}, oldPrune(func(*backend.PruneRequest) {}, func(n int) int { return n + 1 })},
	{"a start again forgets the signals it lost", []string{"child/lost-signals-fail-the-call"}, newRun(func(nr *backend.NewRun) { nr.DropSignals = true })},
}
