package backendtest

import (
	"encoding/json"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("child/end-wakes-its-parent", childEnd)
	register("child/cancelled-with-its-parent", childCascade)
	register("child/end-to-an-old-attempt-is-history", childOldEnd)
}

// childEnd: each way a child ends reaches its parent's call in the write that
// ends it, once, and makes the parked parent due.
func childEnd(t *testing.T, h Harness) {
	for _, s := range []journal.Settlement{{Status: journal.RunDone, Output: []byte(`7`), Codec: "json"}, {Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}},
		{Status: journal.RunCancelled}} {
		f := newFixture(t, h)
		fam := f.family(nil)
		f.status(fam.parent, journal.RunWaiting)
		f.settle(f.claimOne("child", fam.child), s)
		f.status(fam.parent, journal.RunQueued)
		ends := f.signals(fam.parent, address(fam.pass, "pay#0").EndSignal())
		if len(ends) != 1 {
			t.Fatalf("a %s child sent %d ends, want 1", s.Status, len(ends))
		}
		var e journal.ChildEnd
		f.no("decode the end", json.Unmarshal(ends[0].Output, &e))
		if e.Status != s.Status || e.Ref.ID != fam.child || string(e.Out) != string(s.Output) || s.Err != nil && e.Err != s.Err.Msg {
			t.Fatalf("a %s child's end says %+v", s.Status, e)
		}
	}
}

// childCascade: when a parent ends, done or cancelled, each child still live
// is cancelled in the same write, a running one by a request; a detached child
// goes on.
func childCascade(t *testing.T, h Harness) {
	for _, end := range []workflow.RunStatus{journal.RunCancelled, journal.RunDone} {
		f := newFixture(t, h)
		p := f.one("parent")
		pc := f.claimOne("parent", p)
		running := f.callTo(pc, "a#0", "child", "ka", nil).ID
		f.claimOne("child", running)
		queued := f.callTo(pc, "b#0", "child", "kb", nil).ID
		detached := f.callTo(pc, "c#0", "child", "kc", func(nr *backend.NewRun) { nr.Parent.Detached = true }).ID
		if end == journal.RunDone {
			f.done(pc)
		} else {
			f.park(pc, "a#0", "ka")
			f.cancel("a waiting parent", p, true, nil)
		}
		f.status(p, end)
		f.status(queued, journal.RunCancelled)
		if r := f.get(running); r.Status != journal.RunRunning || !r.CancelAsked {
			t.Fatalf("the running child of a %s parent is %s, asked to cancel %v; want running, asked", end, r.Status, r.CancelAsked)
		}
		if r := f.get(detached); r.Status != journal.RunQueued || r.CancelAsked {
			t.Fatalf("the detached child of a %s parent is %s, asked to cancel %v; want queued, not asked", end, r.Status, r.CancelAsked)
		}
	}
}

// childOldEnd: a child that ends after its parent was reset ends into the old
// attempt's history: the parent's new attempt neither reads it nor wakes.
func childOldEnd(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	kid := f.claimOne("child", fam.child)
	f.reset(fam.parent, journal.ResetRequest{From: "pay#0"})
	pc := f.claimOne("parent", fam.parent)
	f.settle(pc, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
	f.settle(kid, journal.Settlement{Status: journal.RunCancelled})
	f.status(fam.parent, journal.RunWaiting)
	if recs := f.records(fam.parent); len(recs) != 0 {
		t.Fatalf("the new attempt reads the old one's child end: %+v", recs)
	}
}
