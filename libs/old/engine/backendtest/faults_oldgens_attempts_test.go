package backendtest_test

import (
	"context"
	"slices"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var oldgenAttemptFaults = []fault{
	{"a child whose call failed is gone", []string{"oldgens/a-failed-call-still-names-its-child"}, row(func(r *backend.RunRow) {
		if r.Flow == "child" && r.Status.Ended() {
			r.Instance = ""
		}
	})},
	{"a line goes by what a child told", []string{"oldgens/a-line-says-what-a-child-did-after-it-told"}, eachStretch(func(_ *journal.View, s *journal.Stretch) {
		if s.Pruned != nil && s.Pruned.Children > 0 {
			s.Pruned.Stood, s.Pruned.Doubt, s.Pruned.NothingLeft = false, false, true
		}
	})},
	{"an attempt stays whole for good", []string{"oldgens/every-attempt-whatever-came-between"}, eachStretch(func(_ *journal.View, s *journal.Stretch) {
		if s.Generation == 2 && s.Attempt == 1 {
			s.Pruned = nil
		}
	})},
	{"an attempt goes while its child runs", []string{"oldgens/every-attempt-whatever-came-between"}, eachStretch(func(_ *journal.View, s *journal.Stretch) {
		if s.Generation == 2 && s.Attempt == 1 && len(s.Children) > 0 {
			s.Children, s.Records, s.Pruned = nil, nil, &journal.PrunedStretch{Stood: true, Children: 1}
		}
	})},
	{"a prune loses the history it does not thin", []string{"oldgens/every-attempt-whatever-came-between", "oldgens/not-while-an-older-attempt-needs-it"},
		afterPrune(func(v *journal.View) {
			if slices.ContainsFunc(v.Past, func(s journal.Stretch) bool { return s.Pruned == nil }) {
				v.Past = nil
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
	{"a view does not say that the run was let go", []string{"oldgens/what-it-called-stays-as-it-is"}, always(on{view: func(v *journal.View) { v.LetGo = false }})},
	{"a run let go starts again on its own", []string{"oldgens/what-it-called-stays-as-it-is"}, always(on{forgives: "Reset"})},
}
