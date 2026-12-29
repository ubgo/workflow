package journal

import (
	"testing"
)

// reader answers View by run id.
func reader(m map[RunID]View) ReadRun {
	return func(id RunID) (View, error) {
		if v, ok := m[id]; ok {
			return v, nil
		}
		return View{}, ErrNotFound
	}
}

// C1 on the guard alone: the grandchild g was started by attempt 1 of k only.
func TestReviewGuardGrandchild(t *testing.T) {
	charge := Record{Key: "card#0", ID: "card", Kind: KindDo, Request: "g/card", Keyed: true, Status: StatusDone, Definite: true, Attempt: 1}
	lost := charge
	lost.Status, lost.Definite = StatusFailed, false
	for name, g := range map[string]View{
		"done":             {Run: "g", Status: RunDone, Attempt: 1, Generation: 1, Records: []Record{charge}},
		"unknown":          {Run: "g", Status: RunFailed, Attempt: 1, Generation: 1, Records: []Record{lost}},
		"job done":         {Run: "g", Status: RunDone, Attempt: 1, Generation: 1, BodyKey: "g/~body", BodyEnd: BodyDone},
		"still running":    {Run: "g", Status: RunRunning, Attempt: 1, Generation: 1},
		"moved to history": {Run: "g", Status: RunDone, Attempt: 2, Generation: 1, Past: []Stretch{{Attempt: 1, Generation: 1, Records: []Record{charge}}}},
	} {
		k := View{Run: "k", Status: RunDone, Attempt: 2, Generation: 1, Past: []Stretch{{Attempt: 1, Generation: 1,
			Records:  []Record{{Key: "charge#0", ID: "charge", Kind: KindCall, Request: "r100", Status: StatusDone, Attempt: 1}},
			Children: []ChildLink{{Record: "charge#0", Run: "g", Identity: "r100"}}}}}
		if asks, _, err := leftBehind(reader(map[RunID]View{"k": k, "g": g}), "k", "pay#0", "pay#0", word{said: true, always: true}, true); len(asks) != 1 || err != nil {
			t.Errorf("%s: the guard asks %v, %v", name, asks, err)
		}
	}
}
