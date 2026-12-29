package journal

import "testing"

// Whoever reads a run's history meets the line of a pruned generation, as a
// copy of its own.
func TestViewTellsAPrunedGeneration(t *testing.T) {
	line := PrunedStretch{Stood: true, Children: 3, Took: true}
	m := &memTable{runs: map[RunID]*RunState{"r": {Run: "r", Status: RunRunning, Generation: 2,
		Past: []*PastState{{Generation: 1, Attempt: 1, Offerable: true, Pruned: &line}}}}}
	v, err := NewStore(m, StoreOptions{}).View(bg, "r")
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Past) != 1 || v.Past[0].Pruned == nil || *v.Past[0].Pruned != line {
		t.Fatalf("history %+v, want the line %+v", v.Past, line)
	}
	v.Past[0].Pruned.Stood = false
	if !line.Stood {
		t.Error("a view shares the line with the store")
	}
}
