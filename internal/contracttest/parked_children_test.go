package contracttest

import (
	"slices"
	"testing"

	"github.com/ubgo/workflow/journal/journaltest/lives"
)

// An order whose later generation calls such children too may leave several refunds behind that wait, and no
// charge (seed 174), or several charges and no refund (123). One of them goes on all the same: the life ends.
func TestChildrenLeftBehindGoOn(t *testing.T) {
	i := slices.IndexFunc(lives.WordGroups, func(g lives.WordGroup) bool { return g.Name == "children that go on after their call" })
	if i < 0 {
		t.Fatal("no such group")
	}
	for seed, deaths := range map[int64]bool{174: false, 123: true} {
		if l := lives.WordGroups[i].Words(t, wordStore(deaths), "o", seed); len(l.Faults) > 0 {
			t.Errorf("seed %d: %v\n%v", seed, l.Faults, l.Log)
		}
	}
}
