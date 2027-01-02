package journal

import (
	"slices"
	"strings"
	"testing"
	"time"
)

// Whoever reads a run's history meets the line of a pruned generation, as a
// copy of its own.
func TestViewTellsAPrunedGeneration(t *testing.T) {
	line := PrunedStretch{Stood: true, Children: 3, Took: true}
	m := &memTable{runs: map[RunID]*RunState{"r": {
		StateIdentity:   StateIdentity{Run: "r"},
		StateGeneration: StateGeneration{Generation: 2},
		StateStanding:   StateStanding{Status: RunRunning},
		StateHistory:    StateHistory{Past: []*PastState{{Generation: 1, Attempt: 1, Offerable: true, Pruned: &line}}},
	}}}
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

// A child charged, went on as new, and its first generation was pruned. Then its parent
// starts it again, and the provider says no to the same key. A new key would charge a
// second time when the first charge stands, and the line that is left cannot say that it
// does not. So whatever was held before the prune is held after it.
func TestAPruneLetsGoOfNoKey(t *testing.T) {
	noon := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	const id = "i/charge~h0#0"
	other := rec(2, "ship#0", StatusDone, keyed)
	for name, c := range map[string]struct {
		was           []Record
		before, after bool // the key is held
	}{
		"done":                               {[]Record{rec(1, "charge#0", StatusDone, keyed)}, true, true},
		"refused":                            {[]Record{rec(1, "charge#0", StatusFailed, keyed, definite)}, false, false},
		"done and given back":                {[]Record{rec(1, "charge#0", StatusDone, keyed), rec(2, "refund#0", StatusDone, keyed, undoes("charge#0"))}, false, false},
		"done, and the refund had no answer": {[]Record{rec(1, "charge#0", StatusDone, keyed), rec(2, "refund#0", StatusFailed, keyed, undoes("charge#0"))}, true, true},
		"refused, beside something that was done": { // the line does not say which of the two
			[]Record{rec(1, "charge#0", StatusFailed, keyed, definite), other}, false, true},
	} {
		t.Run(name, func(t *testing.T) {
			var first []*Stored
			for _, r := range c.was {
				first = append(first, &Stored{Record: r})
			}
			st := &RunState{}
			st.Run, st.Status, st.Instance, st.FirstInstance, st.Generation, st.Attempt = "r", RunQueued, "i", "i", 1, 2
			st.Parent = &Parent{Run: "p"}
			st.Calls = map[string]*Stored{"charge#0": {Record: rec(9, "charge#0", StatusFailed, keyed, definite, attempt(2))}}
			st.Past = []*PastState{{Instance: "i", Generation: 1, Attempt: 1, Called: true, Records: first, Offerable: true, Ended: noon.Add(-time.Hour)}}
			look := func(when string, want bool) {
				t.Helper()
				if got := !slices.Contains(st.declined(false), id); got != want {
					t.Errorf("%s the prune, a start again by the parent keeps the key: %v, want %v", when, got, want)
				}
				v := st.view()
				v.Status = RunFailed
				p, err := newPlanner(v, ResetRequest{From: "charge#0"}, nil)
				if err != nil {
					t.Fatal(err)
				}
				if p.raise[id] == want || len(p.held) > 0 != want {
					t.Errorf("%s the prune, a plan gives a new key: %v, and tells of %d kept keys, want kept: %v", when, p.raise[id], len(p.held), want)
				}
				if notes := strings.Join(v.notesOnNoKey("pay#0"), "\n"); strings.Contains(notes, "it keeps that key") != want {
					t.Errorf("%s the prune, the notes on a child say %q, want the kept key in them: %v", when, notes, want)
				}
			}
			look("before", c.before)
			none := func([]RunID) (bool, error) { return false, nil }
			if _, err := PruneOld(st, noon, Below{Final: none, GaveBack: none}); err != nil || st.Past[0].Pruned == nil {
				t.Fatalf("setting: the generation is not pruned: %v", err)
			}
			look("after", c.after)
		})
	}

	v := view(rec(9, "charge#0", StatusFailed, keyed, definite, attempt(2)))
	v.Attempt, v.Past = 2, []Stretch{{Generation: 1, Attempt: 1, Pruned: &PrunedStretch{Stood: true}}}
	const want = "charge#0 was refused in attempt 2, and generation 1 of attempt 1, which was pruned, may have done it under the same key, so it keeps that key: ask the provider whether it was done"
	if got := v.heldIn(v.stretches()[0])[id].says(""); got != want {
		t.Errorf("the line says %q, want %q", got, want)
	}
	v.Past[0].Pruned.Instance = v.Instance
	if got := v.heldIn(v.stretches()[0])[id].says(""); got != want {
		t.Errorf("a line of the same instance says %q, want %q", got, want)
	}
	v.Past[0].Pruned.Instance = "another" // the run started again, and this is another generation 1
	if held := v.heldIn(v.stretches()[0]); len(held) != 0 {
		t.Errorf("a line of another instance, whose calls had other keys, holds %+v", held)
	}
}
