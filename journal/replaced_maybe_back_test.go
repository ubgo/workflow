package journal

import "testing"

// A yes to making a child again counts what nobody knows about it too: one that was given
// before the child asked for its own refund does not hold after it.
func TestAYesCountsARefundNobodyKnowsAbout(t *testing.T) {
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
}
