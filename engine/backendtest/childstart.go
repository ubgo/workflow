package backendtest

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("child/refused-start-is-a-failed-end", childRefused)
	register("child/refusal-of-a-started-child-is-ignored", childRefusedLate)
	register("child/still-stopping-wakes-the-parent-to-ask-again", childStopping)
	register("child/pruned-is-a-failed-end", childPruned)
	register("versions/manual-row-keeps-its-version", manualRow)
	register("versions/defaults-are-the-latest-builds", latestDefaults)
}

// childRefused: a child with Refused makes no run, and the parent's call gets
// a failed end that says why, a definite no; a repeat adds nothing.
func childRefused(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.one("parent")
	c := f.claimOne("parent", p)
	f.putCall(c, "pay#0", "child", "kid")
	f.park(c, "pay#0", "kid")
	no := f.child(c, "pay#0", "child", "kid", func(nr *engine.NewRun) { nr.Refused = &journal.SavedError{Msg: "not today", Code: "blocked"} })
	for range 2 {
		_, err := f.createOne(no)
		f.no("a refused child", err)
	}
	f.status(p, journal.RunQueued)
	if _, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "child", Key: "kid"}); err == nil {
		t.Errorf("a refused child is a run")
	}
	ends := f.signals(p, address(c, "pay#0").EndSignal())
	if len(ends) != 1 {
		t.Fatalf("%d ends for the call, want 1", len(ends))
	}
	var e journal.ChildEnd
	if err := json.Unmarshal(ends[0].Output, &e); err != nil || e.Status != journal.RunFailed || e.Err != "not today" || e.Code != "blocked" || !e.Definite || e.Ref.ID != "" {
		t.Fatalf("the end: %+v, %v", e, err)
	}
}

// childRefusedLate: when this very call started the child already, a refusal
// of the repeated create changes nothing.
func childRefusedLate(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	cr, err := f.createOne(f.child(fam.pass, "pay#0", "child", "kid", func(nr *engine.NewRun) { nr.Refused = &journal.SavedError{Msg: "no"} }))
	if err != nil || cr.ID != fam.child || !cr.Existing {
		t.Fatalf("a create repeated: %+v, %v; want the child %s", cr, err, fam.child)
	}
	f.status(fam.parent, journal.RunWaiting)
	f.status(fam.child, journal.RunQueued)
}

// childStopping: a child asked for again while its old attempt runs is
// Stopping; the write that ends the attempt makes the parent due, and the
// create then starts the child again.
func childStopping(t *testing.T, h Harness) {
	f := newFixture(t, h)
	fam := f.family(nil)
	kid := f.claimOne("child", fam.child)
	c := f.again(fam)
	nr := f.child(c, "pay#0", "child", "kid", nil)
	cr, err := f.createOne(nr)
	if err != nil || !cr.Stopping || cr.ID != fam.child {
		t.Fatalf("a create while the child runs: %+v, %v; want Stopping", cr, err)
	}
	f.park(c, "pay#0", "kid")
	f.settle(kid, journal.Settlement{Status: journal.RunWaiting}) // asked to cancel by the reset: it ends cancelled
	f.status(fam.child, journal.RunCancelled)
	f.status(fam.parent, journal.RunQueued)
	f.claimOne("parent", fam.parent)
	if cr, err = f.createOne(nr); err != nil || cr.Stopping {
		t.Fatalf("the create after the attempt ended: %+v, %v", cr, err)
	}
	if r := f.get(fam.child); r.Status != journal.RunQueued || r.Attempt != 2 {
		t.Fatalf("the child is %s at attempt %d, want queued at 2", r.Status, r.Attempt)
	}
}

// childPruned: a parent reset after its child was pruned (the prune stopped
// at its bound between the two) gets a failed end that matches ErrNotFound,
// so its call never waits for a run that is gone.
func childPruned(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	fam := f.family(func(nr *engine.NewRun) { nr.ID = "r_0" }) // first by id and first ended: a bounded prune takes it first
	f.done(f.claimOne("child", fam.child))
	f.wait(10 * time.Millisecond)
	f.done(f.claimOne("parent", fam.parent))
	f.wait(10 * time.Millisecond)
	if n, err := p.Prune(f.ctx, engine.PruneRequest{Before: f.now(), N: 1}); n != 1 || err != nil {
		t.Fatalf("prune: %d, %v", n, err)
	}
	f.status(fam.parent, journal.RunDone)
	c := f.again(fam)
	cr, err := f.createOne(f.child(c, "pay#0", "child", "kid", nil))
	if err != nil || !cr.Pruned || cr.Status != journal.RunDone {
		t.Fatalf("a create of a pruned child: %+v, %v; want Pruned, done", cr, err)
	}
	f.park(c, "pay#0", "kid")
	f.status(fam.parent, journal.RunQueued)
	ends := f.signals(fam.parent, address(c, "pay#0").EndSignal())
	var e journal.ChildEnd
	if len(ends) != 1 {
		t.Fatalf("%d ends for the call, want 1", len(ends))
	}
	if err := json.Unmarshal(ends[0].Output, &e); err != nil || e.Status != journal.RunFailed || e.Code != "notfound" || e.Definite || e.Ref.ID != fam.child {
		t.Fatalf("the end: %+v, %v", e, err)
	}
}

// manualRow: a row a claim with Manual creates has its first current version
// and no later claim moves it; Manual changes no row that exists.
func manualRow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(engine.CapFlowVersions)
	claim := func(flow string, v int, manual bool) engine.FlowVersions {
		req := f.request("n1", 1)
		req.Flows[flow], req.Manual = engine.ServedFlow{Versions: []engine.ServedVersion{{Version: v}}}, manual
		_, _, err := f.be.Claim(f.ctx, req)
		f.no("claim", err)
		got, err := f.be.(engine.FlowVersioner).FlowVersion(f.ctx, engine.FlowVersionOp{Flow: flow})
		f.no("read the setting", err)
		return got
	}
	if v := claim("man", 1, true); v.Mode != "set" || v.Current != 1 {
		t.Errorf("a row made in manual mode: %+v", v)
	}
	if v := claim("man", 2, true); v.Current != 1 {
		t.Errorf("a claim moved a manual row to version %d", v.Current)
	}
	if v, err := f.be.(engine.FlowVersioner).FlowVersion(f.ctx, engine.FlowVersionOp{Flow: "read"}); err != nil || v.Mode != "fleet" {
		t.Errorf("a read of a flow with no row: %+v, %v", v, err)
	}
	if v := claim("read", 1, true); v.Mode != "set" {
		t.Errorf("a read made the row, so Manual came too late: %+v", v)
	}
	claim("auto", 1, false)
	if v := claim("auto", 2, true); v.Mode != "fleet" || v.Current != 2 {
		t.Errorf("Manual changed a row that exists: %+v", v)
	}
}

// latestDefaults: the defaults kept for a version are those of the worker
// that started last, whichever claims last.
func latestDefaults(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(engine.CapQueue)
	base := f.now()
	claim := func(node, queue string, since int) {
		req := f.request(node, 0)
		req.Flows["def"] = engine.ServedFlow{Versions: []engine.ServedVersion{{Version: 1, Queue: queue}}, Since: base.Add(time.Duration(since) * time.Second)}
		_, _, err := f.be.Claim(f.ctx, req)
		f.no("claim", err)
	}
	queue := func() string {
		nr := newRun("def", "")
		nr.Version = 0
		return f.get(f.create(nr)[0]).Queue
	}
	claim("n1", "old", 1)
	claim("n2", "new", 2)
	if q := queue(); q != "new" {
		t.Errorf("after a newer worker's claim the default queue is %q", q)
	}
	claim("n1", "old", 1)
	if q := queue(); q != "new" {
		t.Errorf("an older worker's claim brought back the queue %q", q)
	}
}
