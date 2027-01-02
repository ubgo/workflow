package journal

import "testing"

// What the run above holds says whether it took the end that a child sent last. The plan
// and the write both ask it, so each way to know it stands here alone: a call that timed
// out is finished and took no signal.
func TestWhoTookTheEndOfAChild(t *testing.T) {
	at := Address{Instance: "i", Attempt: 1, Key: "pay#0"}
	end := func(signal, kind string, attempt int) Record {
		return Record{Key: "signal~1", Kind: KindSignal, ID: signal, DeliveryID: at.deliveryFrom(kind, "kid", "k", attempt)}
	}
	took := rec(3, "wait#0", StatusDone, kind(KindWait))
	took.Took = "signal~1"
	one, item := 0, 2 // children of the call: a Call has one and no group
	for name, c := range map[string]struct {
		size   int
		call   Status
		recs   []Record
		sealed bool
		want   bool
	}{
		"the call waits":                          {one, StatusWaiting, nil, false, false},
		"the end is kept, and nobody took it":     {one, StatusWaiting, []Record{end(at.EndSignal(), "end", 2)}, false, false},
		"the call took it, and is not saved yet":  {one, StatusWaiting, []Record{end(at.EndSignal(), "end", 2), took}, false, true},
		"it took the end of an earlier attempt":   {one, StatusWaiting, []Record{end(at.EndSignal(), "end", 1), took}, false, false},
		"the call timed out":                      {one, StatusFailed, nil, false, true},
		"a Spawn is done, and its group is open":  {item, StatusDone, nil, false, false},
		"every item ended, as the write knows it": {item, StatusDone, nil, true, true},
		"every item ended, as a signal says":      {item, StatusDone, []Record{{Key: "signal~1", Kind: KindSignal, ID: at.GroupSignal()}}, false, true},
		"the end of the item is kept":             {item, StatusDone, []Record{end(at.EndedSignal(), "ended", 2)}, false, false},
		"a wait took the end of the item":         {item, StatusDone, []Record{end(at.EndedSignal(), "ended", 2), took}, false, true},
	} {
		child := View{Run: "kid", Instance: "k", Attempt: 2, Parent: &Parent{Run: "r", Address: at.String(), Size: c.size}}
		above := startedBy{run: view(c.recs...), call: rec(1, "pay#0", c.call), at: at}
		if got := above.tookEndOf(child, c.sealed); got != c.want {
			t.Errorf("%s: taken %v, want %v", name, got, c.want)
		}
	}
}
