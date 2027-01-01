package backendtest

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var childAgainCases = []testCase{
	{"child/started-again-by-its-call", againStarts},
	{"child/kept-done-delivers-its-end", againKeepDone},
	{"child/still-running-is-not-taken-over", againRunning},
	{"child/signals-taken-are-offered-again", againSignals},
	{"child/started-again-keeps-its-side-of-a-ramp", againRamp},
	{"child/dead-and-cancelled-ends-at-any-claim", deadEnds},
	{"child/goes-no-further-after-a-refund", againForward},
	{"child/is-not-resumed-after-a-refund-above", resumeForward},
	{"child/pruned-starts-nothing", againPruned},
	{"child/a-kept-run-below-is-not-asked", childKeptBelow},
	{"child/a-new-one-waits-for-the-old-one", newWaitsForOld},
	{"child/a-new-one-asks-what-stands-of-the-old-one", newAsksOfOld},
	{"child/started-again-gives-back-its-slots", againSlots},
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
	f.noErr("put", f.be.Put(f.ctx, fam.child, first.Lease, rec("step#0", journal.StatusDone)))
	f.settle(first, nextGeneration(journal.NewInstanceID()))
	f.done(f.claimOne("child", fam.child))
	c := f.resetToCall(fam)
	for range 2 {
		cr, err := f.callAgain(c, func(nr *backend.NewRun) { nr.Version = 2 })
		if err != nil || cr.ID != fam.child || !cr.Existing || cr.Status != journal.RunQueued {
			t.Fatalf("the call made again: %+v, %v; want child %s, existing, queued", cr, err, fam.child)
		}
		r := f.get(fam.child)
		f.check("the child started again", r, fact{"attempt", r.Attempt == 2}, fact{"generation", r.Generation == 1},
			fact{"instance", r.Instance == first.Row.Instance}, fact{"records", r.Records == 0},
			fact{"pin", r.Pin == 2 && r.Version == 2},
			fact{"parent", r.Parent != nil && r.Parent.Run == fam.parent && r.Parent.Address == address(c, "pay#0").String()})
	}
	f.park(c, "pay#0", "kid")
	f.wantStatus(fam.parent, journal.RunWaiting)
	kids := f.claimAs("n1", "child", 10, backend.ServedVersion{Version: 2})
	if len(kids) != 1 || string(kids[0].Begun.Input) != "{}" {
		t.Fatalf("claim took %+v, want the child on its start input", kids)
	}
	f.done(kids[0])
	f.wantStatus(fam.parent, journal.RunQueued)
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
	c := f.resetToCall(fam)
	cr, err := f.callAgain(c, func(nr *backend.NewRun) { nr.KeepDone = true })
	if err != nil || cr.ID != fam.child || cr.Status != journal.RunDone {
		t.Fatalf("the call made again with KeepDone: %+v, %v; want the done child", cr, err)
	}
	if r := f.get(fam.child); r.Attempt != 1 || r.Status != journal.RunDone {
		t.Fatalf("the kept child is %s at attempt %d, want done at 1", r.Status, r.Attempt)
	}
	if n := len(f.signals(fam.parent, address(c, "pay#0").EndSignal())); n != 1 {
		t.Fatalf("the new call got %d ends of the kept child, want 1", n)
	}
	if e := f.endOf(fam, c); e.Status != journal.RunDone || string(e.Out) != "1" {
		t.Fatalf("the end of the kept child is %s with %s, want done with 1", e.Status, e.Out)
	}
	f.park(c, "pay#0", "kid")
	f.wantStatus(fam.parent, journal.RunQueued) // the end came during the pass
}

// againRunning: a child whose pass still runs is not started again: the answer
// says it runs, and it gets no new attempt and no new parent. The reset has
// asked it to stop.
func againRunning(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	kid := f.claimOne("child", fam.child)
	c := f.resetToCall(fam)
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
			f.noErr("deliver", errOf(f.be.Deliver(f.ctx, fam.child, journal.Record{ID: s, Output: []byte(`1`)})))
		}
		kid := f.claimOne("child", fam.child)
		wait := journal.Record{Key: "took#0", ID: "took", Kind: journal.KindWait, Action: "took", Status: journal.StatusDone, Attempt: 1,
			Took: f.signals(fam.child, "took")[0].Key}
		f.noErr("put the wait", f.be.Put(f.ctx, fam.child, kid.Lease, wait))
		f.done(kid)
		if _, err := f.callAgain(f.resetToCall(fam), func(nr *backend.NewRun) { nr.DropSignals = drop }); err != nil {
			t.Fatalf("the call made again: %v", err)
		}
		took, left := len(f.signals(fam.child, "took")), len(f.signals(fam.child, "left"))
		if want := map[bool]int{false: 1, true: 0}[drop]; took != want || left != 1 {
			t.Fatalf("started again with DropSignals %v the child holds %d taken and %d untaken signals, want %d and 1", drop, took, left, want)
		}
	}
}

// againRamp: a child whose call names no version lands on the same side of a
// ramp each time it is started again: the ramp goes by the id of the child, not
// by the id in the new start, which is not used.
func againRamp(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.versioner()
	f.claimAs("n1", "child", 0, backend.ServedVersion{Version: 1}, backend.ServedVersion{Version: 2})
	f.changeVersions(backend.FlowVersionOp{Flow: "child", Mode: "set", Current: 1, Ramp: 2, RampPct: 50, By: "alice"})
	current := func(nr *backend.NewRun) { nr.Version = 0 }
	fam := f.family(current)
	first := f.get(fam.child).Pin
	for n := range 12 { // by chance only one time in 4096
		c := f.resetToCall(fam)
		if _, err := f.callAgain(c, current); err != nil {
			t.Fatalf("the call made again: %v", err)
		}
		if pin := f.get(fam.child).Pin; pin != first {
			t.Fatalf("start %d of the child pinned version %d, want %d as before", n+2, pin, first)
		}
		f.park(c, "pay#0", "kid")
	}
}

// deadEnds: a run that was asked to cancel and whose worker died ends at the
// next claim of any worker, also of one that has no body for it, no free slot, no key of
// it or another queue, and also when its flow is paused. Without that a parent that waits for the
// child to stop would wait for ever.
func deadEnds(t *testing.T, h Harness) {
	const lacksKey = "lacks its key"
	serves := func(flow string, version, max int) func(*backend.ClaimRequest) {
		return func(r *backend.ClaimRequest) {
			r.Max, r.Flows = max, map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: version}}}}
		}
	}
	for name, change := range map[string]func(*backend.ClaimRequest){
		"serves another version": serves("child", 2, 10), "serves another flow": serves("other", 1, 10),
		"has no free slot": serves("child", 1, 0), "finds the flow paused": nil,
		"takes another queue": func(r *backend.ClaimRequest) { r.Queues = []string{"other"} }, lacksKey: func(*backend.ClaimRequest) {},
	} {
		f := newFixture(t, h)
		req := f.request("n2", 10, "child")
		if change != nil {
			change(&req)
		} else {
			if !backend.Has(f.be, backend.CapPause) {
				continue
			}
			p := f.pauser()
			f.noErr("pause", p.SetPaused(f.ctx, backend.PauseTarget{Flow: "child"}, true))
			f.noErr("unpause", p.SetPaused(f.ctx, backend.PauseTarget{Flow: "child"}, false))
		}
		var sealed func(*backend.NewRun)
		if name == lacksKey {
			sealed = func(r *backend.NewRun) { r.KeyHash = "hmac-sha256/h1" }
		}
		fam := f.family(sealed)
		cs := f.claimWith("child", holding("hash:h1"))
		if len(cs) != 1 {
			t.Fatalf("%s: the claim of the child took %v", name, ids(cs))
		}
		old := cs[0]
		c := f.resetToCall(fam)
		if cr, err := f.callAgain(c, sealed); err != nil || !cr.Stopping {
			t.Fatalf("%s: the call made again while its child runs: %+v, %v; want it stopping", name, cr, err)
		}
		f.park(c, "pay#0", "kid")
		f.wantStatus(fam.parent, journal.RunWaiting)
		if change == nil {
			f.noErr("pause", f.pauser().SetPaused(f.ctx, backend.PauseTarget{Flow: "child"}, true))
		}
		f.wait(f.lease + f.lease/4)
		cs, changed, err := f.be.Claim(f.ctx, req)
		if err != nil || len(cs) != 0 {
			t.Fatalf("a claim that %s: %v, %v; want no run", name, ids(cs), err)
		}
		f.wantStatus(fam.child, journal.RunCancelled)
		f.wantStatus(fam.parent, journal.RunQueued) // it asks again now
		if got, ok := journal.ChangeOf(changed, fam.child); !ok || got.Status != journal.RunCancelled {
			t.Fatalf("a claim that %s answered %+v, want the child cancelled", name, changed)
		}
		f.wantLeaseLost("Settle", errOf(f.be.Settle(f.ctx, old.Lease, journal.Settlement{Run: fam.child, Status: journal.RunDone})))
	}
}

// againForward: a child that gave its charge back, or may have, is not started
// again (ErrUnsettled, and nothing changes), and no reset of its parent makes
// the call again (ErrMisuse). The refund here is made after the first reset, by
// a pass the reset had only asked to stop, so only the write that starts the
// child can see it. A refund that got a definite no does not count as one.
func againForward(t *testing.T, h Harness) {
	for name, refund := range map[string]journal.Record{
		"done":     {Status: journal.StatusDone, Definite: true},
		"unknown":  {Status: journal.StatusFailed},
		"declined": {Status: journal.StatusFailed, Definite: true},
	} {
		f := newFixture(t, h)
		fam := f.family(nil)
		kid := f.claimOne("child", fam.child)
		charge := journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "charge", Status: journal.StatusDone, Definite: true, Attempt: 1, Keyed: true,
			Request: kid.Row.Instance + "/charge~h1#0"}
		refund.Key, refund.ID, refund.Kind, refund.Action, refund.Attempt, refund.Keyed = "refund#0", "refund", journal.KindDo, "refund", 1, true
		refund.Request, refund.Compensates = kid.Row.Instance+"/refund~h1#0", "charge#0"
		f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, charge))
		c := f.resetToCall(fam)
		f.noErr("put", f.be.Put(f.ctx, fam.child, kid.Lease, refund))
		f.settle(kid, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no courier"}})
		cr, err := f.callAgain(c, nil)
		if name == "declined" {
			if err != nil || cr.Status != journal.RunQueued {
				t.Fatalf("the call made again over a refund that was declined: %+v, %v; want the child queued", cr, err)
			}
			continue
		}
		f.wantErr("the call made again over a refund that is "+name, err, journal.ErrUnsettled)
		if r := f.get(fam.child); r.Attempt != 1 {
			t.Fatalf("the refused start left the child at attempt %d, want 1", r.Attempt)
		}
		f.settle(c, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "unsettled"}})
		for _, req := range []journal.ResetRequest{{From: "pay#0"}, {From: "pay#0", NextKey: []string{"pay#0"}}, {From: journal.FromStart}} {
			l := f.operatorLease(fam.parent)
			f.wantErr(fmt.Sprintf("the reset %+v of the parent, over a refund that is %s", req, name), errOf(f.be.Reset(f.ctx, fam.parent, l, req)), journal.ErrMisuse)
			f.noErr("give the parent back", errOf(f.be.Settle(f.ctx, l, journal.Settlement{Run: fam.parent, Abandon: true})))
		}
	}
}

// resumeForward: a child that stopped as changed goes on when it is resumed, but
// not after its parent gave back what the call did, or may have: the child would
// do work that nobody gives back any more.
func resumeForward(t *testing.T, h Harness) {
	for name, void := range map[string]*journal.Record{
		"nothing": nil,
		"done":    {Status: journal.StatusDone, Definite: true},
		"unknown": {Status: journal.StatusFailed},
	} {
		f := newFixture(t, h)
		p := f.claimOne("parent", f.createRun("parent"))
		child := f.callTo(p, "pay#0", "child", "kid", nil).ID
		kid := f.claimOne("child", child)
		f.noErr("put", f.be.Put(f.ctx, child, kid.Lease, journal.Record{
			Key:      "charge#0",
			ID:       "charge",
			Kind:     journal.KindDo,
			Action:   "charge",
			Request:  kid.Row.Instance + "/charge~h1#0",
			Keyed:    true,
			Attempt:  1,
			Status:   journal.StatusDone,
			Definite: true,
		}))
		if void != nil {
			void.Key, void.ID, void.Kind, void.Action, void.Attempt, void.Keyed = "void#0", "void", journal.KindDo, "void", 1, true
			void.Request, void.Compensates = p.Row.Instance+"/void~h1#0", "pay#0"
			f.noErr("put", f.be.Put(f.ctx, p.Row.ID, p.Lease, *void))
		}
		f.settle(kid, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "other code"}})
		_, err := f.be.Resume(f.ctx, child)
		if void == nil {
			f.noErr("resume a changed child", err)
			f.wantStatus(child, workflow.StatusQueued)
			continue
		}
		f.wantErr("resume a child whose call was given back: "+name, err, journal.ErrMisuse)
		f.wantStatus(child, workflow.StatusChanged)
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
	p := f.createRun("parent")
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

// childKeptBelow: with KeepDone a done run below the child is taken as it is.
// What an older call of that run left behind is then no reason to refuse the
// start of the child.
func childKeptBelow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	do := func(key string, attempt int) journal.Record {
		return journal.Record{
			Key:     key,
			ID:      journal.SignalName(key),
			Kind:    journal.KindDo,
			Action:  "act",
			Request: "req-" + key,
			Keyed:   true,
			Attempt: attempt,
			Status:  journal.StatusDone,
		}
	}
	down := journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}}
	top := f.createRun("top")
	c := f.claimOne("top", top)
	mid := f.callTo(c, "kid#0", "mid", "kid", nil).ID
	f.park(c, "kid#0", "kid")
	k := f.claimOne("mid", mid)
	low := f.callTo(k, "sub#0", "low", "sub", nil).ID
	f.park(k, "sub#0", "sub")
	l := f.claimOne("low", low)
	deep := f.callTo(l, "deep#0", "deep", "deep", nil).ID
	d := f.claimOne("deep", deep)
	f.settle(l, down)
	f.reset(low, journal.ResetRequest{From: "deep#0", NextKey: []string{"deep#0"}}) // deep is replaced
	l = f.claimOne("low", low)
	f.noErr("put", f.be.Put(f.ctx, deep, d.Lease, do("charge#0", 1))) // and charged since
	f.settle(d, journal.Settlement{Status: journal.RunCancelled})
	f.noErr("put", f.be.Put(f.ctx, low, l.Lease, do("other#0", 2)))
	f.done(l) // another way
	f.settle(f.claimOne("mid", mid), down)
	f.settle(f.claimOne("top", top), down)
	f.reset(top, journal.ResetRequest{From: "kid#0", KeepDone: true})
	c = f.claimOne("top", top)
	f.putCall(c, "kid#0", "mid", "kid")
	_, err := f.tryCreate(f.child(c, "kid#0", "mid", "kid", func(nr *backend.NewRun) { nr.KeepDone = true }))
	f.noErr("the start that the plan and the reset took", err)
}

// callForNewChild is the call made again after a reset with NextKey: it asks for
// a new child in place of the old one.
func (f *fixture) callForNewChild(c backend.Claimed) (backend.Created, error) {
	return f.tryCreate(f.child(c, "pay#0", "child", journal.WithDecline("kid", 1), func(nr *backend.NewRun) { nr.Parent.Identity = "kid" }))
}

// newWaitsForOld: a call asks for a new child in place of one that still acts.
// The old one is asked to stop, and the new one is not made before the old one
// has ended: until then the answer names no run. What the old one did up to its
// end is then judged, and that refusal changes nothing.
func newWaitsForOld(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	old := f.claimOne("child", fam.child)
	next := journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}}
	f.reset(fam.parent, next)
	c := f.claimOne("parent", fam.parent)
	f.putCall(c, "pay#0", "child", "kid")
	for range 2 {
		cr, err := f.callForNewChild(c)
		if err != nil || !cr.Stopping || cr.ID != "" || cr.Existing || cr.Unstarted {
			t.Fatalf("a new child while the old one acts: %+v, %v; want no run, still stopping", cr, err)
		}
	}
	f.park(c, "pay#0", "kid")
	f.wantStatus(fam.parent, journal.RunWaiting)
	f.noErr("put", f.be.Put(f.ctx, fam.child, old.Lease, chargeRecord(old)))
	f.settle(old, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: &journal.SavedError{Msg: "stopped"}})
	f.wantStatus(fam.parent, journal.RunQueued) // it asks again now
	c = f.claimOne("parent", fam.parent)
	if _, err := f.callForNewChild(c); !errors.Is(err, journal.ErrUnsettled) {
		t.Fatalf("a new child over a charge nobody was asked about: %v, want ErrUnsettled", err)
	}
	if cs := f.claim("n1", 10, "child"); len(cs) != 0 {
		t.Fatalf("run %s was made all the same", cs[0].Row.ID)
	}
	f.settle(c, journal.Settlement{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "asks", Code: "changed+" + journal.CodeUnsettled}})
	f.reset(fam.parent, next) // said once more, now that it ended
	c = f.claimOne("parent", fam.parent)
	f.putCall(c, "pay#0", "child", "kid")
	if cr, err := f.callForNewChild(c); err != nil || cr.ID == "" || cr.ID == fam.child || cr.Existing || cr.Stopping {
		t.Fatalf("a new child after a yes: %+v, %v", cr, err)
	}
}

// newAsksOfOld: a reset with NextKey allows a second charge although the old
// child took one. The parent keeps that permission, for the run it was given
// for, so it still holds after a later reset that does not say NextKey. The old
// child gets no new attempt: the reset cancels it.
func newAsksOfOld(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	old := f.claimOne("child", fam.child)
	f.noErr("put", f.be.Put(f.ctx, fam.child, old.Lease, chargeRecord(old)))
	f.settle(old, journal.Settlement{Status: journal.RunFailed, Anchor: "charge#0", Err: &journal.SavedError{Msg: "no label"}})
	f.reset(fam.parent, journal.ResetRequest{From: "pay#0", NextKey: []string{"pay#0"}})
	if v := f.view(fam.parent); v != nil && (len(v.Accepted) != 1 || v.Accepted[fam.child] == "") {
		t.Fatalf("the parent holds the yes as %v, want one for run %s", v.Accepted, fam.child)
	}
	f.reset(fam.parent, journal.ResetRequest{From: journal.FromBody})
	c := f.claimOne("parent", fam.parent)
	f.putCall(c, "pay#0", "child", "kid")
	cr, err := f.callForNewChild(c)
	if err != nil || cr.ID == "" || cr.ID == fam.child {
		t.Fatalf("a new child after a yes and a second reset: %+v, %v", cr, err)
	}
	if r := f.get(fam.child); r.Attempt != 1 || r.Status != journal.RunCancelled {
		t.Fatalf("the old child is %s at attempt %d, want cancelled at 1", r.Status, r.Attempt)
	}
}

// againSlots: a child started again gives back the slots of its old attempt in the
// write that starts it. An attempt that stopped has none any more, so this is one
// whose worker died: the child is queued and may wait for long, and a slot it kept
// would be of no use to anybody.
func againSlots(t *testing.T, h Harness) {
	f := newFixture(t, h)
	l := f.limiter()
	key := journal.LimitKey{Key: "tenant", Max: 1}
	fam := f.family(nil)
	if !f.admit(f.claimOne("child", fam.child), nil, key) {
		t.Fatal("the first run under the key was refused")
	}
	f.wait(f.lease * 3 / 4)
	c := f.resetToCall(fam)
	f.wait(f.lease / 2) // the child's lease ends; the parent's goes on
	if _, n, err := l.Holders(f.ctx, key.Key, 10); err != nil || n != 1 {
		t.Fatalf("%d runs hold the key, %v; want the dead worker's: the case shows nothing", n, err)
	}
	if cr, err := f.callAgain(c, nil); err != nil || cr.Status != journal.RunQueued {
		t.Fatalf("the call made again over a dead worker's child: %+v, %v; want it queued", cr, err)
	}
	if !f.admit(f.claimOne("other", f.createRun("other")), nil, key) {
		t.Fatal("another run is refused: the child started again keeps the slot of its old attempt")
	}
}
