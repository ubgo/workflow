package journal_test

import (
	"testing"

	"github.com/ubgo/workflow/journal"
)

// The first attempt was pruned to a line. Two later ones each made the same Spawn with the
// same item. That is one run, which undo knows under the newest call alone, so only that one
// is named to a person. A Spawn of which one item was not asked again is named too.
func TestASpawnMadeTwiceIsNamedOnce(t *testing.T) {
	spawned := func(attempt int, runs ...journal.RunID) journal.Stretch {
		s := journal.Stretch{Instance: "r1", Generation: 1, Attempt: attempt,
			Records: []journal.Record{{Key: "runs#0", ID: "runs", Kind: journal.KindSpawn, Status: journal.StatusDone, Attempt: attempt}}}
		for _, r := range runs {
			s.Children = append(s.Children, journal.ChildLink{Run: r, Record: "runs#0", Identity: "r1/runs/" + string(r)})
		}
		return s
	}
	line := journal.Stretch{Instance: "r1", Generation: 1, Attempt: 1, Pruned: &journal.PrunedStretch{Stood: true, Children: 1}}
	for name, c := range map[string]struct {
		older []journal.RunID
		want  []int // the attempts that are named
	}{
		"the same item":               {[]journal.RunID{"a"}, []int{3}},
		"one item was not made again": {[]journal.RunID{"a", "b"}, []int{3, 2}},
	} {
		now := spawned(3, "a")
		v := journal.View{Run: "r", Status: journal.RunFailed, Instance: "r1", Generation: 1, Attempt: 3,
			Records: now.Records, Children: now.Children, Past: []journal.Stretch{line, spawned(2, c.older...)}}
		var got []int
		for _, at := range v.AskedAgain(line) {
			got = append(got, at.Attempt)
		}
		if len(got) != len(c.want) || got[0] != c.want[0] || got[len(got)-1] != c.want[len(c.want)-1] {
			t.Errorf("%s: the Spawns of attempts %v are named, want %v", name, got, c.want)
		}
	}
}
