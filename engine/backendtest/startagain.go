package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("child/started-again-by-its-call", againStarts)
	register("child/kept-done-delivers-its-end", againKeepDone)
	register("child/still-running-is-not-taken-over", againRunning)
	register("child/signals-taken-are-offered-again", againSignals)
	register("child/unknown-compensation-needs-an-answer", againUnsettled)
	register("child/pruned-starts-nothing", againPruned)
}

// callAgain makes the family's call again in the pass c.
func (f *fixture) callAgain(c engine.Claimed, edit func(*engine.NewRun)) (engine.Created, error) {
	return f.createOne(f.child(c, "pay#0", "child", "kid", edit))
}

// againStarts: a parent's call made again after the parent's reset starts the
// child it names again: its next attempt from its start, in its first
// generation on its start input, on the version the call names, at the new
// call. A Create repeated for that call changes nothing more. The end of the
// new attempt wakes the parent.
func againStarts(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	first := f.claimOne("child", fam.child)
	f.no("put", f.be.Put(f.ctx, fam.child, first.Lease, rec("step#0", journal.StatusDone)))
	f.settle(first, next(journal.NewInstanceID()))
	f.done(f.claimOne("child", fam.child))
	c := f.again(fam)
	for range 2 {
		cr, err := f.callAgain(c, func(nr *engine.NewRun) { nr.Version = 2 })
		if err != nil || cr.ID != fam.child || !cr.Existing || cr.Status != journal.RunQueued {
			t.Fatalf("the call made again: %+v, %v; want child %s, existing, queued", cr, err, fam.child)
		}
		r := f.get(fam.child)
		f.all("the child started again", r, check{"attempt", r.Attempt == 2}, check{"generation", r.Generation == 1},
			check{"instance", r.Instance == first.Row.Instance}, check{"records", r.Records == 0},
			check{"pin", r.Pin == 2 && r.Version == 2},
			check{"parent", r.Parent != nil && r.Parent.Run == fam.parent && r.Parent.Address == address(c, "pay#0").String()})
	}
	f.park(c, "pay#0", "kid")
	f.status(fam.parent, journal.RunWaiting)
	kids := f.claimAs("n1", "child", 10, engine.ServedVersion{Version: 2})
	if len(kids) != 1 || string(kids[0].Begun.Input) != "{}" {
		t.Fatalf("claim took %+v, want the child on its start input", kids)
	}
	f.done(kids[0])
	f.status(fam.parent, journal.RunQueued)
	if n := len(f.signals(fam.parent, address(c, "pay#0").EndSignal())); n != 1 {
		t.Fatalf("the call made again got %d ends, want 1", n)
	}
}

// againKeepDone: with KeepDone a child that ended done is not started again:
// the write delivers its saved end to the new call.
func againKeepDone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	f.done(f.claimOne("child", fam.child))
	c := f.again(fam)
	cr, err := f.callAgain(c, func(nr *engine.NewRun) { nr.KeepDone = true })
	if err != nil || cr.ID != fam.child || cr.Status != journal.RunDone {
		t.Fatalf("the call made again with KeepDone: %+v, %v; want the done child", cr, err)
	}
	if r := f.get(fam.child); r.Attempt != 1 || r.Status != journal.RunDone {
		t.Fatalf("the kept child is %s at attempt %d, want done at 1", r.Status, r.Attempt)
	}
	if n := len(f.signals(fam.parent, address(c, "pay#0").EndSignal())); n != 1 {
		t.Fatalf("the new call got %d ends of the kept child, want 1", n)
	}
	f.park(c, "pay#0", "kid")
	f.status(fam.parent, journal.RunQueued) // the end came during the pass
}

// againRunning: a child whose pass still runs is returned as running and left
// to it: no new attempt, no new parent. The reset asked it to stop.
func againRunning(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	kid := f.claimOne("child", fam.child)
	c := f.again(fam)
	cr, err := f.callAgain(c, nil)
	if err != nil || cr.ID != fam.child || !cr.Existing || cr.Status != journal.RunRunning {
		t.Fatalf("the call made again while its child runs: %+v, %v; want the child, running", cr, err)
	}
	if r := f.get(fam.child); r.Status != journal.RunRunning || r.Attempt != 1 || !r.CancelAsked {
		t.Fatalf("the running child is %s at attempt %d, asked to cancel %v; want running at 1, asked", r.Status, r.Attempt, r.CancelAsked)
	}
	if _, err := f.be.Renew(f.ctx, fam.child, kid.Lease, f.lease); err != nil {
		t.Fatalf("the running child's pass lost its lease to the call made again: %v", err)
	}
}

// againSignals: a child started again reads every signal it had, taken or
// not; with DropSignals only those no wait took.
func againSignals(t *testing.T, h Harness) {
	for _, drop := range []bool{false, true} {
		f := newFixture(t, h)
		fam := f.family(nil)
		for _, s := range []string{"took", "left"} {
			f.no("deliver", only(f.be.Deliver(f.ctx, fam.child, journal.Record{ID: s, Output: []byte(`1`)})))
		}
		kid := f.claimOne("child", fam.child)
		wait := journal.Record{Key: "took#0", ID: "took", Kind: journal.KindWait, Action: "took", Status: journal.StatusDone, Attempt: 1,
			Took: f.signals(fam.child, "took")[0].Key}
		f.no("put the wait", f.be.Put(f.ctx, fam.child, kid.Lease, wait))
		f.done(kid)
		if _, err := f.callAgain(f.again(fam), func(nr *engine.NewRun) { nr.DropSignals = drop }); err != nil {
			t.Fatalf("the call made again: %v", err)
		}
		took, left := len(f.signals(fam.child, "took")), len(f.signals(fam.child, "left"))
		if want := map[bool]int{false: 1, true: 0}[drop]; took != want || left != 1 {
			t.Fatalf("started again with DropSignals %v the child holds %d taken and %d untaken signals, want %d and 1", drop, took, left, want)
		}
	}
}

// againUnsettled: a child holding an effect whose compensation nobody knows
// the outcome of is not started again (ErrUnsettled, nothing changed) until
// the parent's reset says the effect stands: NewRun.KeepCompensated.
func againUnsettled(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	kid := f.claimOne("child", fam.child)
	charge := journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "charge", Status: journal.StatusDone, Attempt: 1, Keyed: true,
		Request: kid.Row.Instance + "/charge~h1#0"}
	refund := journal.Record{Key: "refund#0", ID: "refund", Kind: journal.KindDo, Action: "refund", Status: journal.StatusFailed, Attempt: 1, Keyed: true,
		Request: kid.Row.Instance + "/refund~h1#0", Compensates: "charge#0"}
	f.no("put", f.be.Put(f.ctx, fam.child, kid.Lease, charge, refund))
	f.settle(kid, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "refund timed out"}, Anchor: "refund#0"})
	f.no("reset the parent", only(f.be.Reset(f.ctx, fam.parent, f.operator(fam.parent), journal.ResetRequest{From: "pay#0", KeepCompensated: []string{"pay#0"}})))
	c := f.claimOne("parent", fam.parent)
	f.putCall(c, "pay#0", "child", "kid")
	_, err := f.callAgain(c, nil)
	f.is("the call made again over an unknown refund", err, journal.ErrUnsettled)
	if r := f.get(fam.child); r.Attempt != 1 {
		t.Fatalf("the refused start left the child at attempt %d, want 1", r.Attempt)
	}
	cr, err := f.callAgain(c, func(nr *engine.NewRun) { nr.KeepCompensated = []string{journal.EveryEffect} })
	if err != nil || cr.Status != journal.RunQueued {
		t.Fatalf("the call made again with KeepCompensated: %+v, %v; want the child queued", cr, err)
	}
}

// againPruned: a call that names a child whose run is pruned starts nothing
// and is told so, with the child's final status.
func againPruned(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	old := newRun("child", "kid")
	old.LibraryKey = true
	id := f.create(old)[0]
	f.done(f.claimOne("child", id))
	f.wait(10 * time.Millisecond)
	if n := f.prune(10); n != 1 {
		t.Fatalf("pruned %d runs, want the done child", n)
	}
	p := f.one("parent")
	c := f.claimOne("parent", p)
	f.putCall(c, "pay#0", "child", "kid")
	cr, err := f.callAgain(c, nil)
	if err != nil || cr.ID != id || !cr.Existing || !cr.Pruned || cr.Status != journal.RunDone {
		t.Fatalf("a call of a pruned child: %+v, %v; want run %s pruned, done", cr, err, id)
	}
	if cs := f.claim("n1", 10, "child"); len(cs) != 0 {
		t.Fatalf("the call of a pruned child started run %s", cs[0].Row.ID)
	}
	if r, err := f.be.Get(f.ctx, workflow.RunRef{ID: id}); err != nil || r.Status != journal.RunDone || r.Flow != "child" || r.Key != "kid" {
		t.Fatalf("the pruned child reads %+v, %v; want its flow, key and final status", r, err)
	}
}
