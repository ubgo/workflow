package backendtest

import (
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("changed/child-stops-the-parent-waiting-on-it", changedStops)
	register("changed/acts-on-the-child-wake-the-parent", changedWakes)
	register("changed/parent-not-waiting-on-it-goes-on", changedLeaves)
}

// childChanged settles the queued child of flow as changed.
func (f *fixture) childChanged(flow string, id workflow.RunID) {
	f.t.Helper()
	c := f.claimOne(flow, id)
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("step#0", journal.StatusDone))) // a plain job is not resumed
	f.settle(c, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "charge#0 is gone", Code: "changed"}})
}

// stoppedBy fails the case unless the run stands changed because of child.
func (f *fixture) stoppedBy(id, child workflow.RunID) {
	f.t.Helper()
	if r := f.get(id); r.Status != journal.RunChanged || r.ChangedBy != child || r.Err == nil {
		f.t.Fatalf("the parent of a changed child is %s, by %q, error %v; want changed by %s", r.Status, r.ChangedBy, r.Err, child)
	}
}

// changedStops: a child that stops as changed stops, in the same write, the
// parent parked on it; one whose pass runs stops when that pass parks on it.
func changedStops(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	f.childChanged("child", fam.child)
	f.stoppedBy(fam.parent, fam.child)

	p := f.one("parent2")
	pc := f.claimOne("parent2", p)
	kid := f.callTo(pc, "pay#0", "child2", "kid2", nil).ID
	f.childChanged("child2", kid)
	f.status(p, journal.RunRunning)
	f.park(pc, "pay#0", "kid2")
	f.stoppedBy(p, kid)
}

// childActs are the acts that end a changed child's mark, by name.
var childActs = map[string]func(f *fixture, child workflow.RunID){
	"Resume": func(f *fixture, id workflow.RunID) { f.t.Helper(); f.no("resume", only(f.be.Resume(f.ctx, id))) },
	"Cancel": func(f *fixture, id workflow.RunID) { f.t.Helper(); f.cancel("a changed child", id, true, nil) },
	"Reset": func(f *fixture, id workflow.RunID) {
		f.t.Helper()
		f.reset(id, journal.ResetRequest{From: journal.FromStart})
	},
}

// changedWakes: a resume, a cancel or a reset of the child alone makes the
// parent it stopped due in the same write, and every parent further up; a
// cancelled child's end is there for the call to take.
func changedWakes(t *testing.T, h Harness) {
	for name, act := range childActs {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, h)
			top := f.one("top")
			tc := f.claimOne("top", top)
			mid := f.callTo(tc, "pay#0", "mid", "m", nil).ID
			f.park(tc, "pay#0", "m")
			mc := f.claimOne("mid", mid)
			child := f.callTo(mc, "pay#0", "child", "k", nil).ID
			f.park(mc, "pay#0", "k")
			f.childChanged("child", child)
			f.stoppedBy(mid, child)
			f.stoppedBy(top, mid)
			act(f, child)
			for _, id := range []workflow.RunID{mid, top} {
				if r := f.get(id); r.Status != journal.RunQueued || r.ChangedBy != "" || r.Err != nil {
					t.Fatalf("after the child's %s a run above it is %s, by %q, error %v; want queued", name, r.Status, r.ChangedBy, r.Err)
				}
			}
			if n := len(f.signals(mid, address(mc, "pay#0").EndSignal())); (n == 1) != (name == "Cancel") {
				t.Fatalf("after the child's %s its parent holds %d ends", name, n)
			}
			mc = f.claimOne("mid", mid)
			if name != "Cancel" { // the mark is cleared where it landed: the parent waits again
				f.park(mc, "pay#0", "k")
				f.status(mid, journal.RunWaiting)
			}
		})
	}
}

// changedLeaves: a parent parked on something else goes on waiting for it, and
// one that is done stays done.
func changedLeaves(t *testing.T, h Harness) {
	f := newFixture(t, h)
	detach := func(nr *backend.NewRun) { nr.Parent.Detached = true }
	p := f.one("parent")
	pc := f.claimOne("parent", p)
	a := f.callTo(pc, "pay#0", "child", "ka", detach).ID
	f.settle(pc, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
	f.childChanged("child", a)
	f.status(p, journal.RunWaiting)
	f.no("deliver", only(f.be.Deliver(f.ctx, p, journal.Record{ID: "ok", Output: []byte(`1`)})))
	pc = f.claimOne("parent", p)
	b := f.callTo(pc, "pay#1", "child", "kb", detach).ID
	f.done(pc)
	f.childChanged("child", b)
	f.status(p, journal.RunDone)
}
