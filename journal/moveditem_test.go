package journal

import (
	"strings"
	"testing"
)

// An earlier attempt gave item A to ship#0, and its child gave something back. ship#0 has
// item B now and stays. When ship#1 is made again with A, the start of that child is refused:
// the plan says so, and only of an item that no call has.
func TestThePlanTellsOfAnItemThatMayMove(t *testing.T) {
	kid := View{Run: "kid", Key: "i/ship/spawn/A#0", Status: RunFailed, Instance: "k", Generation: 1, Attempt: 1,
		Records: []Record{rec(1, "charge#0", StatusDone, keyed), rec(2, "refund#0", StatusDone, keyed, undoes("charge#0"))}}
	other := View{Run: "other", Key: "i/ship/spawn/B#0", Status: RunDone, Instance: "o", Generation: 1, Attempt: 1}
	read := reader(map[RunID]View{"kid": kid, "other": other})
	gone := ChildLink{Run: "kid", Record: "ship#0", Identity: "i/ship/spawn/A#0"}
	for name, c := range map[string]struct {
		now  []ChildLink // beside item B
		last Record
		want bool
	}{
		"another Spawn of the id": {nil, rec(2, "ship#1", StatusFailed, kind(KindSpawn)), true},
		"no Spawn of the id":      {nil, rec(2, "mail#0", StatusFailed, kind(KindSpawn)), false},
		"ship#0 has it still":     {[]ChildLink{gone}, rec(2, "ship#1", StatusFailed, kind(KindSpawn)), false},
	} {
		v := view(rec(1, "ship#0", StatusDone, kind(KindSpawn)), c.last)
		v.Attempt = 2
		v.Children = append(c.now, ChildLink{Run: "other", Record: "ship#0", Identity: "i/ship/spawn/B#0"})
		v.Past = []Stretch{{Instance: v.Instance, Generation: 1, Attempt: 1, Children: []ChildLink{gone},
			Records: []Record{rec(1, "ship#0", StatusDone, kind(KindSpawn))}}}
		p, err := PlanReset(v, ResetRequest{From: c.last.Key}, read)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if said := strings.Contains(strings.Join(p.Notes, "\n"), "if ship#1 asks for that item now"); said != c.want {
			t.Errorf("%s: said %v, want %v: %q", name, said, c.want, p.Notes)
		}
	}
}
