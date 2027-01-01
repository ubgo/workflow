package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

var oldgenWordCases = []testCase{
	{"oldgens/a-line-says-what-a-child-did-after-it-told", oldgensOldWord},
}

// oldgensOldWord: a detached child told its parent that it did nothing, and was reset alone
// once the parent had gone on. The line that a prune leaves goes by what the child, or a run
// below it, did by now, and not by what it told.
func oldgensOldWord(t *testing.T, h Harness) {
	do := func(key, of string, s journal.Status) journal.Record {
		return journal.Record{Key: key, ID: journal.SignalName(key), Kind: journal.KindDo, Action: "act", Request: "req-" + key,
			Keyed: true, Compensates: of, Attempt: 1, Status: s, Definite: true}
	}
	again := func(r journal.Record) journal.Record { r.Attempt = 2; return r }
	charge, refund := again(do("charge#0", "", journal.StatusDone)), again(do("refund#0", "charge#0", journal.StatusDone))
	look := journal.Record{Key: "look#0", ID: "look", Kind: journal.KindRun, ReadOnly: true, Attempt: 2, Status: journal.StatusDone}
	f := newFixture(t, h)
	f.pruner()
	for _, tc := range []struct {
		name    string
		of      string // what the call of the child is to give back
		did     []journal.Record
		isBelow bool // a run below the child did it
		want    journal.PrunedStretch
	}{
		{"it only read", "", []journal.Record{look}, false, journal.PrunedStretch{Children: 1, NothingLeft: true}},
		{"its body did it all, and saved no call", "", nil, false, journal.PrunedStretch{Stood: true, Children: 1, Doubt: true}},
		{"it charged", "", []journal.Record{charge}, false, journal.PrunedStretch{Stood: true, Children: 1, Doubt: true}},
		{"it charged, and gave it back", "", []journal.Record{charge, refund}, false,
			journal.PrunedStretch{Children: 1, NothingLeft: true, GaveBack: true}},
		{"a run below it charged", "", []journal.Record{charge}, true, journal.PrunedStretch{Stood: true, Children: 1, Doubt: true}},
		{"it was a refund, and went through", "sold#0", []journal.Record{charge}, false,
			journal.PrunedStretch{Stood: true, Children: 1, GaveBack: true, Doubt: true}},
	} {
		t.Log(tc.name)
		parent, child, grand := "parent "+tc.name, "child "+tc.name, "grand "+tc.name
		id := f.createRun(parent)
		c := f.claimOne(parent, id)
		if tc.of != "" {
			f.noErr("put", f.be.Put(f.ctx, id, c.Lease, do(tc.of, "", journal.StatusDone)))
		}
		kid := f.callTo(c, "pay#0", child, "kid "+tc.name, detached).ID
		k := f.claimOne(child, kid)
		f.noErr("put", f.be.Put(f.ctx, kid, k.Lease, do("charge#0", "", journal.StatusFailed)))
		f.settle(k, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: &journal.SavedError{Msg: "declined"}})
		f.noErr("put the end of the call", f.be.Put(f.ctx, id, c.Lease, journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindCall, Action: child,
			Request: "kid " + tc.name, Child: "kid " + tc.name, Compensates: tc.of, Attempt: 1,
			Status: journal.StatusFailed, Definite: true, NoEffect: true, NothingLeft: true,
			Err: &journal.SavedError{Msg: "declined", End: &journal.ChildEnd{Status: journal.RunFailed, Definite: true, NoEffect: true, NothingLeft: true}}}))
		f.continueAsNew(c)

		f.reset(kid, journal.ResetRequest{From: "charge#0"})
		k = f.claimOne(child, kid)
		if tc.isBelow {
			below := f.callTo(k, "ship#0", grand, "grand "+tc.name, detached).ID
			g := f.claimOne(grand, below)
			for _, r := range tc.did {
				r.Attempt = 1
				f.noErr("put below", f.be.Put(f.ctx, below, g.Lease, r))
			}
			f.done(g)
		} else if len(tc.did) > 0 {
			f.noErr("put again", f.be.Put(f.ctx, kid, k.Lease, tc.did...))
		}
		f.done(k)
		f.wait(time.Second)
		f.prune(10)
		past := f.history(id)
		if len(past) != 1 {
			t.Fatalf("%s: the history is %+v, want one line", tc.name, past)
		}
		f.wantLine(past[0], 1, 1, tc.want)
	}
}
