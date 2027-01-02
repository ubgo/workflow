package backendtest

import (
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var changeCases = []testCase{
	{"changes/a-write-answers-every-run-it-changed", changesOfWrites},
	{"changes/a-continue-names-both-generations", changesOfContinue},
	{"changes/a-refused-write-answers-none", changesOfRefusals},
	{"changed/child-stops-the-parent-waiting-on-it", changedStops},
	{"changed/acts-on-the-child-wake-the-parent", changedWakes},
	{"changed/parent-not-waiting-on-it-goes-on", changedLeaves},
}

// changesOfWrites: the answer of every write that can change the status of a run
// names all runs it changed, others than its own included.
func changesOfWrites(t *testing.T, h Harness) {
	for name, write := range statusWrites {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, h)
			write(f, f.family(nil))
		})
	}
}

// statusWrites are the writes of changesOfWrites, by name. Each is made on a new
// family.
var statusWrites = map[string]func(f *fixture, fam family){
	"a cancel ends the child too": func(f *fixture, fam family) {
		f.changesMatch(func() ([]journal.Change, error) { return f.be.Cancel(f.ctx, fam.parent) }, fam.parent, fam.child)
	},
	"a child done wakes its parent": func(f *fixture, fam family) {
		c := f.claimOne("child", fam.child)
		f.changesMatch(settling(f, c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`), Codec: journal.JSONCodec}), fam.parent, fam.child)
	},
	"a child failed wakes its parent": func(f *fixture, fam family) {
		f.changesMatch(settling(f, f.claimOne("child", fam.child), stopped(journal.RunFailed)), fam.parent, fam.child)
	},
	"a changed child stops its parent, and its resume wakes the parent": func(f *fixture, fam family) {
		c := f.claimOne("child", fam.child)
		f.noErr("put", f.be.Put(f.ctx, fam.child, c.Lease, rec("step#0", journal.StatusDone)))
		f.changesMatch(settling(f, c, stopped(journal.RunChanged)), fam.parent, fam.child)
		f.changesMatch(func() ([]journal.Change, error) { return f.be.Resume(f.ctx, fam.child) }, fam.parent, fam.child)
	},
	"the cancel of a changed child wakes its parent": func(f *fixture, fam family) {
		f.childChanged("child", fam.child)
		f.changesMatch(func() ([]journal.Change, error) { return f.be.Cancel(f.ctx, fam.child) }, fam.parent, fam.child)
	},
	"the reset of a changed child wakes its parent": func(f *fixture, fam family) {
		f.childChanged("child", fam.child)
		l := f.operatorLease(fam.child)
		f.changesMatch(func() ([]journal.Change, error) {
			return f.be.Reset(f.ctx, fam.child, l, journal.ResetRequest{From: journal.FromStart})
		}, fam.parent, fam.child)
	},
	"a settle of a run asked to cancel": func(f *fixture, fam family) {
		c := f.claimOne("child", fam.child)
		f.cancel("the running child", fam.child, false, nil)
		f.changesMatch(settling(f, c, journal.Settlement{Status: journal.RunWaiting}), fam.parent, fam.child)
	},
	"a give-back of a run asked to cancel": func(f *fixture, fam family) {
		c := f.claimOne("child", fam.child)
		f.cancel("the running child", fam.child, false, nil)
		f.changesMatch(settling(f, c, journal.Settlement{Abandon: true}), fam.parent, fam.child)
	},
	"a give-back": func(f *fixture, fam family) {
		f.changesMatch(settling(f, f.claimOne("child", fam.child), journal.Settlement{Abandon: true}), fam.child)
	},
	"a claim that ends a run whose worker died": func(f *fixture, fam family) {
		f.claimOne("child", fam.child)
		f.cancel("the running child", fam.child, false, nil)
		f.wait(f.lease + f.lease/4)
		f.changesMatch(func() ([]journal.Change, error) {
			_, cs, err := f.be.Claim(f.ctx, f.request("n2", 10, "child"))
			return cs, err
		}, fam.parent, fam.child)
	},
	"a signal wakes a waiting run": func(f *fixture, fam family) {
		f.changesMatch(func() ([]journal.Change, error) {
			return f.be.Deliver(f.ctx, fam.parent, journal.Record{ID: "go", Output: []byte(`1`), DeliveryID: "d1"})
		}, fam.parent, fam.child)
	},
	"a reset cancels the child of the call that runs again": func(f *fixture, fam family) {
		l := f.operatorLease(fam.parent)
		f.changesMatch(func() ([]journal.Change, error) {
			return f.be.Reset(f.ctx, fam.parent, l, journal.ResetRequest{From: "pay#0"})
		}, fam.parent, fam.child)
	},
	"a child started again": func(f *fixture, fam family) {
		f.settle(f.claimOne("child", fam.child), stopped(journal.RunFailed))
		c := f.resetToCall(fam)
		f.changesMatch(func() ([]journal.Change, error) {
			cr, err := f.tryCreate(f.child(c, "pay#0", "child", "kid", nil))
			return cr.Changes, err
		}, fam.child)
	},
	"an admission that ends a run asked to cancel": func(f *fixture, fam family) {
		f.need(backend.CapLimits)
		key := journal.LimitKey{Key: "one", Max: 1}
		held := f.claimOne("held", f.createRun("held"))
		if !f.admit(held, nil, key) {
			f.t.Fatal("the first run of the key was refused")
		}
		c := f.claimOne("child", fam.child)
		f.cancel("the running child", fam.child, false, nil)
		f.changesMatch(func() ([]journal.Change, error) {
			ok, cs, err := f.limiter().Admit(f.ctx, backend.Admission{Run: fam.child, Lease: c.Lease, Keys: []journal.LimitKey{key}})
			if ok {
				f.t.Errorf("a full key admitted a run")
			}
			return cs, err
		}, fam.parent, fam.child)
	},
	"a cancel of every match": func(f *fixture, fam family) {
		f.need(backend.CapQuery)
		f.changesMatch(func() ([]journal.Change, error) {
			_, cs, err := f.querier().CancelMatching(f.ctx, backend.RunQuery{Flow: "parent", Limit: 10})
			return cs, err
		}, fam.parent, fam.child)
	},
}

// settling is the Settle of the claimed run, as changesMatch takes it.
func settling(f *fixture, c backend.Claimed, s journal.Settlement) func() ([]journal.Change, error) {
	s.Run = c.Row.ID
	return func() ([]journal.Change, error) { return f.be.Settle(f.ctx, c.Lease, s) }
}

// stopped is a settlement that stops a run with an error.
func stopped(s journal.RunStatus) journal.Settlement {
	return journal.Settlement{Status: s, Err: &journal.SavedError{Msg: "why"}}
}

// changesOfContinue: the answer to a continue as new names the generation that
// ended and the instance of the next.
func changesOfContinue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("cont")
	c := f.claimOne("cont", id)
	cs, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: id, Status: journal.RunQueued,
		Continue: &journal.Continue{Input: []byte(`{"n":2}`), Codec: journal.JSONCodec, Instance: "i_next"}})
	f.noErr("continue", err)
	got, ok := journal.ChangeOf(cs, id)
	moved := got.Was == journal.RunRunning && got.Status == journal.RunQueued
	begins := got.Next == "i_next" && got.Instance == c.Row.Instance && got.Generation == 1
	if !ok || len(cs) != 1 || !moved || !begins {
		t.Fatalf("a continue answered %+v", cs)
	}
}

// changesOfRefusals: a write that is refused, or that only leaves a request,
// answers no change.
func changesOfRefusals(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("ref")
	old := f.claimOne("ref", id)
	if cs, err := f.be.Cancel(f.ctx, id); err != nil || len(cs) != 0 {
		t.Errorf("a cancel request: %+v, %v", cs, err)
	}
	f.done(old)
	for what, write := range map[string]func() ([]journal.Change, error){
		"a late settle": func() ([]journal.Change, error) {
			return f.be.Settle(f.ctx, old.Lease, journal.Settlement{Run: id, Status: journal.RunFailed})
		},
		"a cancel": func() ([]journal.Change, error) { return f.be.Cancel(f.ctx, id) },
		"a resume": func() ([]journal.Change, error) { return f.be.Resume(f.ctx, id) },
		"a reset, no lease": func() ([]journal.Change, error) {
			return f.be.Reset(f.ctx, id, old.Lease, journal.ResetRequest{From: journal.FromBody})
		},
		"a signal to nobody": func() ([]journal.Change, error) {
			return f.be.Deliver(f.ctx, id, journal.Record{ID: "go", Output: []byte(`1`)})
		},
	} {
		if cs, err := write(); err == nil || len(cs) != 0 {
			t.Errorf("%s of a done run: %+v, %v; want an error and no change", what, cs, err)
		}
	}
}

// stoppedBy fails the case unless the run stands changed because of child.
func (f *fixture) stoppedBy(id, child workflow.RunID) {
	f.t.Helper()
	if r := f.get(id); r.Status != journal.RunChanged || r.ChangedBy != child || r.Err == nil {
		f.t.Fatalf("the parent of a changed child is %s, by %q, error %v; want changed by %s", r.Status, r.ChangedBy, r.Err, child)
	}
}

// changedStops: a child that stops as changed also stops the parent that waits
// for it, in the same write. A parent whose pass still runs stops when that pass
// settles to wait for the child.
func changedStops(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	f.childChanged("child", fam.child)
	f.stoppedBy(fam.parent, fam.child)

	p := f.createRun("parent2")
	pc := f.claimOne("parent2", p)
	kid := f.callTo(pc, "pay#0", "child2", "kid2", nil).ID
	f.childChanged("child2", kid)
	f.wantStatus(p, journal.RunRunning)
	f.park(pc, "pay#0", "kid2")
	f.stoppedBy(p, kid)
}

// changedWakes: a resume, a cancel or a reset of the child alone makes the
// parent it stopped due, and every run above that, in the same write. The end of
// a cancelled child is there for the call to read.
func changedWakes(t *testing.T, h Harness) {
	for name, act := range childActs {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, h)
			top := f.createRun("top")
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
			if name != "Cancel" { // the parent makes the call again and waits for its child
				f.park(mc, "pay#0", "k")
				f.wantStatus(mid, journal.RunWaiting)
			}
		})
	}
}

// changedLeaves: a parent parked on something else goes on waiting for it, and
// one that is done stays done.
func changedLeaves(t *testing.T, h Harness) {
	f := newFixture(t, h)
	detach := func(nr *backend.NewRun) { nr.Parent.Detached = true }
	p := f.createRun("parent")
	pc := f.claimOne("parent", p)
	a := f.callTo(pc, "pay#0", "child", "ka", nil).ID
	f.settle(pc, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ok#0", Signal: "ok"}}})
	f.childChanged("child", a)
	f.wantStatus(p, journal.RunWaiting)
	f.noErr("deliver", errOf(f.be.Deliver(f.ctx, p, journal.Record{ID: "ok", Output: []byte(`1`)})))
	pc = f.claimOne("parent", p)
	b := f.callTo(pc, "pay#1", "child", "kb", detach).ID
	f.done(pc)
	f.childChanged("child", b)
	f.wantStatus(p, journal.RunDone)
}
