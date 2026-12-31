package backendtest

import (
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("changes/a-write-answers-every-run-it-changed", changesOfWrites)
	register("changes/a-continue-names-both-generations", changesOfContinue)
	register("changes/a-refused-write-answers-none", changesOfRefusals)
}

// told runs a write and holds its answer to the one rule of design 6.2.2: it
// names each of the runs whose status the write changed, once, with the status
// before and after, and no other. What changed is read from the rows, never
// from the answer. A run the write started a pass of is not named.
func (f *fixture) told(write func() []journal.Change, runs ...workflow.RunID) {
	f.t.Helper()
	was := map[workflow.RunID]workflow.RunStatus{}
	for _, id := range runs {
		was[id] = f.get(id).Status
	}
	cs := write()
	changed := 0
	for _, id := range runs {
		r := f.get(id)
		c, ok := journal.ChangeOf(cs, id)
		want := r.Status != was[id] && r.Status != journal.RunRunning
		switch {
		case ok != want:
			f.t.Errorf("run of flow %s went from %s to %s; the write answered %+v", r.Flow, was[id], r.Status, cs)
		case !ok:
		case c.Was != was[id] || c.Status != r.Status || c.Flow != r.Flow || c.Version != r.Pin || c.Instance != r.Instance ||
			c.Generation != r.Generation || c.Attempt != r.Attempt || c.Next != "":
			f.t.Errorf("the change %+v is not that of the row %+v", c, r)
		}
		if want {
			changed++
		}
	}
	if changed == 0 {
		f.t.Errorf("the write changed none of the runs: the case shows nothing")
	}
	if len(cs) != changed {
		f.t.Errorf("%d changes for %d runs: %+v", len(cs), changed, cs)
	}
}

// changesOfWrites: every write that can change a run's status, with an effect
// on another run where it can have one.
func changesOfWrites(t *testing.T, h Harness) {
	stop := func(s journal.RunStatus) journal.Settlement {
		return journal.Settlement{Status: s, Err: &journal.SavedError{Msg: "why"}}
	}
	settle := func(f *fixture, c backend.Claimed, s journal.Settlement) func() []journal.Change {
		s.Run = c.Row.ID
		return func() []journal.Change {
			cs, err := f.be.Settle(f.ctx, c.Lease, s)
			f.no("settle", err)
			return cs
		}
	}
	answer := func(f *fixture, cs []journal.Change, err error) []journal.Change { f.no("the write", err); return cs }
	cases := map[string]func(f *fixture, fam family){
		"a cancel ends the child too": func(f *fixture, fam family) {
			f.told(func() []journal.Change { cs, err := f.be.Cancel(f.ctx, fam.parent); return answer(f, cs, err) }, fam.parent, fam.child)
		},
		"a child done wakes its parent": func(f *fixture, fam family) {
			c := f.claimOne("child", fam.child)
			f.told(settle(f, c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`), Codec: journal.JSONCodec}), fam.parent, fam.child)
		},
		"a child failed wakes its parent": func(f *fixture, fam family) {
			f.told(settle(f, f.claimOne("child", fam.child), stop(journal.RunFailed)), fam.parent, fam.child)
		},
		"a changed child stops its parent, and each act that ends it wakes the parent": func(f *fixture, fam family) {
			c := f.claimOne("child", fam.child)
			f.no("put", f.be.Put(f.ctx, fam.child, c.Lease, rec("step#0", journal.StatusDone)))
			f.told(settle(f, c, stop(journal.RunChanged)), fam.parent, fam.child)
			f.told(func() []journal.Change { cs, err := f.be.Resume(f.ctx, fam.child); return answer(f, cs, err) }, fam.parent, fam.child)
		},
		"a settle of a run asked to cancel": func(f *fixture, fam family) {
			c := f.claimOne("child", fam.child)
			f.cancel("the running child", fam.child, false, nil)
			f.told(settle(f, c, journal.Settlement{Status: journal.RunWaiting}), fam.parent, fam.child)
		},
		"a give-back of a run asked to cancel": func(f *fixture, fam family) {
			c := f.claimOne("child", fam.child)
			f.cancel("the running child", fam.child, false, nil)
			f.told(settle(f, c, journal.Settlement{Abandon: true}), fam.parent, fam.child)
		},
		"a give-back": func(f *fixture, fam family) {
			f.told(settle(f, f.claimOne("child", fam.child), journal.Settlement{Abandon: true}), fam.child)
		},
		"a claim that ends a run whose worker died": func(f *fixture, fam family) {
			f.expiring()
			f.claimOne("child", fam.child)
			f.cancel("the running child", fam.child, false, nil)
			f.wait(f.lease + f.lease/4)
			f.told(func() []journal.Change {
				_, cs, err := f.be.Claim(f.ctx, f.request("n2", 10, "child"))
				return answer(f, cs, err)
			}, fam.parent, fam.child)
		},
		"a signal wakes a waiting run": func(f *fixture, fam family) {
			f.told(func() []journal.Change {
				cs, err := f.be.Deliver(f.ctx, fam.parent, journal.Record{ID: "go", Output: []byte(`1`), DeliveryID: "d1"})
				return answer(f, cs, err)
			}, fam.parent, fam.child)
		},
		"a reset cancels the child of the call that runs again": func(f *fixture, fam family) {
			l := f.operator(fam.parent)
			f.told(func() []journal.Change {
				cs, err := f.be.Reset(f.ctx, fam.parent, l, journal.ResetRequest{From: "pay#0"})
				return answer(f, cs, err)
			}, fam.parent, fam.child)
		},
		"a child started again": func(f *fixture, fam family) {
			f.settle(f.claimOne("child", fam.child), stop(journal.RunFailed))
			c := f.again(fam)
			f.told(func() []journal.Change {
				cr, err := f.createOne(f.child(c, "pay#0", "child", "kid", nil))
				return answer(f, cr.Changes, err)
			}, fam.child)
		},
		"an admission that ends a run asked to cancel": func(f *fixture, fam family) {
			f.need(backend.CapLimits)
			key := journal.LimitKey{Key: "one", Max: 1}
			held := f.claimOne("held", f.one("held"))
			if ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: held.Row.ID, Lease: held.Lease, Keys: []journal.LimitKey{key}}); !ok || err != nil {
				f.t.Fatalf("the holder: %v, %v", ok, err)
			}
			c := f.claimOne("child", fam.child)
			f.cancel("the running child", fam.child, false, nil)
			f.told(func() []journal.Change {
				ok, cs, err := f.limiter().Admit(f.ctx, backend.Admission{Run: fam.child, Lease: c.Lease, Keys: []journal.LimitKey{key}})
				if ok {
					f.t.Errorf("a full key admitted a run")
				}
				return answer(f, cs, err)
			}, fam.parent, fam.child)
		},
		"a cancel of every match": func(f *fixture, fam family) {
			f.need(backend.CapQuery)
			f.told(func() []journal.Change {
				_, cs, err := f.be.(backend.Querier).CancelMatching(f.ctx, backend.RunQuery{Flow: "parent", Limit: 10})
				return answer(f, cs, err)
			}, fam.parent, fam.child)
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) { f := newFixture(t, h); run(f, f.family(nil)) })
	}
}

// changesOfContinue: a continue is named with the generation that ended and
// the instance of the next.
func changesOfContinue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("cont")
	c := f.claimOne("cont", id)
	cs, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: id, Status: journal.RunQueued,
		Continue: &journal.Continue{Input: []byte(`{"n":2}`), Codec: journal.JSONCodec, Instance: "i_next"}})
	f.no("continue", err)
	got, ok := journal.ChangeOf(cs, id)
	if !ok || len(cs) != 1 || got.Next != "i_next" || got.Instance != c.Row.Instance || got.Generation != 1 || got.Status != journal.RunQueued || got.Was != journal.RunRunning {
		t.Fatalf("a continue answered %+v", cs)
	}
}

// changesOfRefusals: a write that is refused, or that only leaves a request,
// answers no change.
func changesOfRefusals(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.one("ref")
	old := f.claimOne("ref", id)
	if cs, err := f.be.Cancel(f.ctx, id); err != nil || len(cs) != 0 {
		t.Errorf("a cancel request: %+v, %v", cs, err)
	}
	f.settle(old, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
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
