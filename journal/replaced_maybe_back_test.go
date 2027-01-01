package journal

import (
	"strings"
	"testing"
)

// A child charged, and nobody knows what became of its own refund. The question before a new
// child takes its place, and the note after the yes, say that the charge may be back. A yes
// that was given before the refund was asked for does not cover that.
func TestWhatAReplacedChildMayHaveGivenBack(t *testing.T) {
	charge := rec(1, "charge#0", StatusDone, keyed)
	kid := View{Run: "kid", Key: "i/pay~hA#0", Status: RunFailed, Instance: "k", Generation: 1, Attempt: 1, Records: []Record{charge}}
	before, err := standsNow(reader(map[RunID]View{"kid": kid}), "kid")
	if err != nil || before == "" {
		t.Fatalf("setting: %q, %v", before, err)
	}
	kid.Records = append(kid.Records, rec(2, "refund#0", StatusFailed, keyed, undoes("charge#0")))
	read := reader(map[RunID]View{"kid": kid})
	if after, err := standsNow(read, "kid"); err != nil || after == before {
		t.Errorf("a yes from before the refund holds after it: %q, %v", after, err)
	}

	v := view(rec(1, "pay#0", StatusFailed, kind(KindCall), request("i/pay~hA#0")))
	v.Children = []ChildLink{{Run: "kid", Record: "pay#0", Identity: "i/pay~hA#0"}}
	asks, err := childWalk{read: read, call: "pay#0"}.askAbout("kid", "pay#0", compensationClaim{})
	if err != nil || len(asks.asks) != 1 || !strings.Contains(asks.asks[0].what, "made charge#0 in attempt 1, which may have been given back") {
		t.Errorf("the question is %+v, %v", asks.asks, err)
	}
	p, err := PlanReset(v, ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}, read)
	if err != nil {
		t.Fatal(err)
	}
	const says = "charge#0 of it is done, and may have been given back, and is made again under a new key"
	if !strings.Contains(strings.Join(p.Notes, "\n"), says) {
		t.Errorf("notes %q, want %q", p.Notes, says)
	}
}
