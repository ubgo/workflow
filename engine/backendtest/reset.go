package backendtest

import (
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var resetCases = []testCase{
	{"reset/next-attempt-from-a-call", resetFromCall},
	{"reset/counts-a-declined-body", resetDeclines},
	{"reset/ends-the-lease-it-ran-under", resetFenced},
	{"reset/child-alone-withdraws-its-end", resetChildAlone},
	{"reset/child-alone-makes-its-old-word-old", resetChildOfACancelled},
	{"reset/does-only-what-was-seen", resetSeen},
}

// resetFromCall: a reset starts the run's next attempt: the records before
// the call stay, that call and the later ones go to the history of the attempt
// that made them, the signals they took are offered again, and the run is due.
func resetFromCall(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("rc")
	f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "go", Output: []byte(`1`)})))
	c := f.claimOne("rc", id)
	took := rec("go#0", journal.StatusDone)
	took.Kind, took.ID, took.Took = journal.KindWait, "go", f.signals(id, "go")[0].Key
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone), rec("b#0", journal.StatusDone), took))
	f.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
	f.reset(id, journal.ResetRequest{From: "b#0"})
	r := f.get(id)
	f.check("the reset run", r, fact{"status", r.Status == journal.RunQueued}, fact{"attempt", r.Attempt == 2}, fact{"generation", r.Generation == 1},
		fact{"instance", r.Instance == c.Row.Instance}, fact{"error", r.Err == nil})
	recs := f.records(id)
	if len(recs) != 2 || recs[0].Kind != journal.KindSignal || recs[1].Key != "a#0" {
		t.Fatalf("after a reset from b#0 the pass reads %+v, want the signal and a#0", recs)
	}
	if backend.Has(f.be, backend.CapView) {
		v, err := f.viewer().View(f.ctx, id)
		f.noErr("view", err)
		if len(v.Past) != 1 || v.Past[0].Attempt != 1 || len(v.Past[0].Records) != 2 || len(v.Attempts) != 1 || v.Attempts[0].Status != journal.RunFailed {
			t.Fatalf("the history after the reset is %+v, attempts %+v; want attempt 1, failed, with b#0 and go#0", v.Past, v.Attempts)
		}
	}
	f.claimOne("rc", id)
}

// resetDeclines: a job whose last try was a definite no under its key is reset, and the no is
// counted under the key of its body. The row, the snapshot and the next pass all
// say the count, so the next try sends another key.
func resetDeclines(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("rd")
	c := f.claimOne("rd", id)
	declined := &journal.SavedError{Msg: "card declined"}
	f.settle(c, journal.Settlement{Status: journal.RunFailed, BodyTries: 1, BodyDefinite: true, BodyKeyed: true, BodyErr: declined})
	if r := f.get(id); !r.BodyDefinite || r.BodyTries != 1 {
		t.Fatalf("the failed job's row says %d tries, definite %v; want 1, definite", r.BodyTries, r.BodyDefinite)
	}
	f.reset(id, journal.ResetRequest{From: journal.FromBody})
	key := journal.BodyKey(c.Row.Instance)
	s, err := f.be.Snapshot(f.ctx, id)
	f.noErr("snapshot", err)
	r := f.get(id)
	if r.Declines[key] != 1 || s.Declines[key] != 1 || r.BodyTries != 0 || r.BodyDefinite {
		t.Fatalf("after the reset the row counts %v, the snapshot %v, %d tries; want 1 under %s and no try", r.Declines, s.Declines, r.BodyTries, key)
	}
	if b := f.claimOne("rd", id).Begun; b.Declines[key] != 1 {
		t.Fatalf("the next pass is told %v, want 1 under %s", b.Declines, key)
	}
}

// resetFenced: a reset needs the operator's lease and ends it in its own
// write: the run is claimable at once, and a second reset under the same lease
// changes nothing.
func resetFenced(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("rf")
	f.done(f.claimOne("rf", id))
	req := journal.ResetRequest{From: journal.FromBody}
	f.wantLeaseLost("Reset", errOf(f.be.Reset(f.ctx, id, journal.Lease{}, req)))
	lease := f.operatorLease(id)
	f.wantLeaseLost("Reset", errOf(f.be.Reset(f.ctx, id, journal.Lease{Token: lease.Token + "x"}, req)))
	f.wantStatus(id, journal.RunDone)
	f.noErr("reset", errOf(f.be.Reset(f.ctx, id, lease, req)))
	f.wantLeaseLost("Reset", errOf(f.be.Reset(f.ctx, id, lease, req)))
	if r := f.get(id); r.Status != journal.RunQueued || r.Attempt != 2 {
		t.Fatalf("after one reset and three refused ones the run is %s at attempt %d, want queued at 2", r.Status, r.Attempt)
	}
	f.claimOne("rf", id)
}

// resetChildAlone: a reset or a resume of a failed child alone takes its end
// back, as long as the parent has not read it, and the next end is a new
// delivery. After the parent read the end both are refused and change nothing.
func resetChildAlone(t *testing.T, h Harness) {
	acts := map[string]func(f *fixture, child backend.Claimed) error{
		"Resume": func(f *fixture, c backend.Claimed) error { return errOf(f.be.Resume(f.ctx, c.Row.ID)) },
		"Reset": func(f *fixture, c backend.Claimed) error {
			lease := f.operatorLease(c.Row.ID)
			_, err := f.be.Reset(f.ctx, c.Row.ID, lease, journal.ResetRequest{From: journal.FromStart})
			if err != nil {
				f.noErr("give back", errOf(f.be.Settle(f.ctx, lease, journal.Settlement{Run: c.Row.ID, Abandon: true})))
			}
			return err
		},
	}
	for name, act := range acts {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, h)
			p := f.createRun("parent")
			pc := f.claimOne("parent", p)
			child := f.callTo(pc, "pay#0", "child", "kid", nil).ID
			end := address(pc, "pay#0").EndSignal()
			fail := func() backend.Claimed {
				c := f.claimOne("child", child)
				f.noErr("put", f.be.Put(f.ctx, child, c.Lease, rec("step#0", journal.StatusDone)))
				f.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
				if n := len(f.signals(p, end)); n != 1 {
					t.Fatalf("the parent holds %d ends of its failed child, want 1", n)
				}
				return c
			}
			f.noErr(name+" before the parent took the end", act(f, fail()))
			if n := len(f.signals(p, end)); n != 0 {
				t.Fatalf("%s left %d ends of the child at the parent, want none", name, n)
			}
			c := fail()
			f.noErr("take the end", f.be.Put(f.ctx, p, pc.Lease, journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindCall, Action: "child",
				Child: "kid", Status: journal.StatusFailed, Attempt: 1, Took: f.signals(p, end)[0].Key}))
			was := f.get(child)
			f.wantErr(name+" after the parent took the end", act(f, c), journal.ErrMisuse)
			if r := f.get(child); r.Status != journal.RunFailed || r.Attempt != was.Attempt {
				t.Fatalf("the refused %s left the child %s at attempt %d, want failed at %d", name, r.Status, r.Attempt, was.Attempt)
			}
		})
	}
}

// resetChildOfACancelled: nobody takes the end of a detached child any more, since its parent
// was cancelled. A reset or a resume of the child alone is let through then, and marks the link
// to it in the same write, and the link of the run above to the parent, which told its own end
// already.
func resetChildOfACancelled(t *testing.T, h Harness) {
	acts := map[string]func(f *fixture, child workflow.RunID){
		"Resume": func(f *fixture, id workflow.RunID) { f.noErr("resume", errOf(f.be.Resume(f.ctx, id))) },
		"Reset":  func(f *fixture, id workflow.RunID) { f.reset(id, journal.ResetRequest{From: journal.FromStart}) },
	}
	for name, act := range acts {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, h)
			top := f.createRun("top")
			tc := f.claimOne("top", top)
			parent := f.callTo(tc, "sell#0", "parent", "shop", nil).ID
			f.park(tc, "sell#0", "shop")
			pc := f.claimOne("parent", parent)
			child := f.callTo(pc, "pay#0", "child", "kid", func(nr *backend.NewRun) { nr.Parent.Detached = true }).ID
			f.park(pc, "pay#0", "kid")
			c := f.claimOne("child", child)
			f.noErr("put", f.be.Put(f.ctx, child, c.Lease, rec("step#0", journal.StatusDone)))
			f.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
			f.cancel("the parent", parent, true, nil)
			isMarked := func(id workflow.RunID) bool {
				v, err := f.viewer().View(f.ctx, id)
				f.noErr("view", err)
				if len(v.Children) != 1 {
					t.Fatalf("setting: run %s has the children %+v, want one", id, v.Children)
				}
				return v.Children[0].WentOn
			}
			if isMarked(parent) || isMarked(top) {
				t.Fatal("a link is marked before the child went on")
			}
			act(f, child)
			if !isMarked(parent) || !isMarked(top) {
				t.Fatalf("after the %s the link to the child is marked %v, and the one to its parent %v; want both", name, isMarked(parent), isMarked(top))
			}
		})
	}
}
