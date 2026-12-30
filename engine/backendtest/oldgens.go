package backendtest

import (
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// The old generations of a run that continued as new are pruned while it lives
// (design 4.18, "How an ended generation is pruned").
func init() {
	register("oldgens/a-live-run-keeps-a-line", oldgensLine)
	register("oldgens/a-line-for-each-attempt", oldgensAttempts)
	register("oldgens/a-running-pass-notices-nothing", oldgensRunning)
	register("oldgens/not-before-the-cut-off", oldgensCutOff)
	register("oldgens/not-of-a-run-that-stopped", oldgensStopped)
	register("oldgens/not-while-a-run-below-is-not-final", oldgensBelow)
	register("oldgens/lets-its-children-go", oldgensLetGo)
	register("oldgens/a-child-asked-for-again-is-held-again", oldgensHeldAgain)
	register("oldgens/a-failed-call-still-names-its-child", oldgensFailedCall)
	register("oldgens/every-attempt-whatever-came-between", oldgensBetween)
	register("oldgens/a-late-end-goes-with-its-generation", oldgensLateEnd)
	register("oldgens/not-while-an-older-attempt-needs-it", oldgensSettled)
	register("oldgens/a-line-says-what-was-given-back", oldgensGaveBack)
	register("oldgens/what-it-called-stays-as-it-is", oldgensStays)
	register("oldgens/up-to-n-runs-and-not-counted", oldgensBound)
	register("child/lost-signals-fail-the-call", oldgensLostSignals)
}

// history is the run's past stretches; the case is skipped on a backend that
// shows none.
func (f *fixture) history(id workflow.RunID) []journal.Stretch {
	f.t.Helper()
	v := f.view(id)
	if v == nil {
		f.t.Skip("the backend shows no whole run")
	}
	return v.Past
}

// line fails the case unless the stretch is the line of a pruned generation.
func (f *fixture) line(s journal.Stretch, generation, attempt int, want journal.PrunedStretch) {
	f.t.Helper()
	if s.Pruned == nil || *s.Pruned != want || s.Generation != generation || s.Attempt != attempt || len(s.Records)+len(s.Children) != 0 {
		f.t.Fatalf("the history says %+v (pruned %+v), want the line of generation %d, attempt %d: %+v", s, s.Pruned, generation, attempt, want)
	}
}

// goOn ends the generation of the pass by continuing as new.
func (f *fixture) goOn(c backend.Claimed) {
	f.t.Helper()
	f.settle(c, next(journal.NewInstanceID()))
}

// oldgensLine: what an old generation did shrinks to one line, whether
// anything of it stands and whether it took signals; the generation that runs
// keeps its own, and a signal sent twice is still kept once.
func oldgensLine(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.one("og")
	send := func() {
		f.no("deliver", only(f.be.Deliver(f.ctx, id, journal.Record{ID: "ev", DeliveryID: "ev-1", Output: []byte(`1`)})))
	}
	send()
	c := f.claimOne("og", id)
	took := rec("ev#0", journal.StatusDone)
	took.Kind, took.ID, took.Took = journal.KindWait, "ev", f.signals(id, "ev")[0].Key
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone), took))
	f.goOn(c)
	c = f.claimOne("og", id)
	read := rec("r#0", journal.StatusDone)
	read.ReadOnly = true
	f.no("put", f.be.Put(f.ctx, id, c.Lease, read))
	f.goOn(c)
	c = f.claimOne("og", id)
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("b#0", journal.StatusDone)))
	f.settle(c, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ev#0", Signal: "ev"}}})
	f.wait(time.Second)
	before := f.get(id)
	f.prune(10)
	past := f.history(id)
	if len(past) != 2 {
		t.Fatalf("the history has %d stretches, want 2 lines", len(past))
	}
	f.line(past[0], 1, 1, journal.PrunedStretch{Stood: true, Took: true})
	f.line(past[1], 2, 1, journal.PrunedStretch{})
	send()
	r := f.get(id)
	f.all("the run after the prune", r, check{"status", r.Status == journal.RunWaiting}, check{"generation", r.Generation == 3},
		check{"instance", r.Instance == before.Instance && r.FirstInstance == before.FirstInstance})
	if recs := f.records(id); len(recs) != 1 || recs[0].ID != "b#0" {
		t.Fatalf("the generation that runs reads %+v, want b#0 alone", recs)
	}
}

// oldgensAttempts: each attempt made inside a generation leaves its own line.
func oldgensAttempts(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.one("og")
	c := f.claimOne("og", id)
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusFailed)))
	f.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}})
	f.reset(id, journal.ResetRequest{From: journal.FromStart})
	c = f.claimOne("og", id)
	read := rec("r#0", journal.StatusDone)
	read.ReadOnly, read.Attempt = true, 2
	f.no("put", f.be.Put(f.ctx, id, c.Lease, read))
	f.goOn(c)
	f.wait(time.Second)
	f.prune(10)
	past := f.history(id)
	if len(past) != 2 {
		t.Fatalf("the history has %d stretches, want one line for each attempt", len(past))
	}
	f.line(past[0], 1, 1, journal.PrunedStretch{Stood: true}) // nobody knows whether a#0 happened
	f.line(past[1], 1, 2, journal.PrunedStretch{})
}

// oldgensRunning: the pass that runs meanwhile keeps its lease and its records.
func oldgensRunning(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.one("og")
	c := f.claimOne("og", id)
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
	f.goOn(c)
	c = f.claimOne("og", id)
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("b#0", journal.StatusDone)))
	f.wait(time.Second)
	f.prune(10)
	if past := f.history(id); len(past) != 1 || past[0].Pruned == nil {
		t.Fatalf("the history of a running run is %+v, want one line", past)
	}
	f.no("put after the prune", f.be.Put(f.ctx, id, c.Lease, rec("c#0", journal.StatusDone)))
	if recs := f.records(id); len(recs) != 2 {
		t.Fatalf("the pass has %+v, want b#0 and c#0", recs)
	}
	f.done(c)
}

// oldgensCutOff: a generation is as old as its end, not as its run's start.
func oldgensCutOff(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	id := f.one("og")
	put := func() {
		c := f.claimOne("og", id)
		f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
		f.goOn(c)
	}
	put()
	f.wait(time.Second)
	cut := f.now()
	f.wait(time.Second)
	put()
	_, err := p.Prune(f.ctx, backend.PruneRequest{Before: cut, N: 10})
	f.no("prune", err)
	past := f.history(id)
	if len(past) != 2 || past[0].Pruned == nil || past[1].Pruned != nil || len(past[1].Records) != 1 {
		t.Fatalf("the history is %+v, want a line for the generation that ended before the cut-off and all of the other", past)
	}
}

// oldgensStopped: a failed run can still be reset, and one that ended goes as
// a whole: neither loses a generation.
func oldgensStopped(t *testing.T, h Harness) {
	for _, end := range []journal.Settlement{{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}}, {Status: journal.RunChanged, Err: &journal.SavedError{Msg: "changed"}}} {
		f := newFixture(t, h)
		f.pruner()
		id := f.one("og")
		c := f.claimOne("og", id)
		f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
		f.goOn(c)
		f.settle(f.claimOne("og", id), end)
		f.wait(time.Second)
		f.prune(10)
		if past := f.history(id); len(past) == 0 || past[0].Pruned != nil || len(past[0].Records) != 1 {
			t.Fatalf("the history of a %s run is %+v, want all of it", end.Status, past)
		}
	}
}

// oldgensBelow: a generation stays while a run below it, at any depth, may
// still act or be reset, and the one after it does not wait for that.
func oldgensBelow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.one("parent")
	c := f.claimOne("parent", id)
	kid := f.callTo(c, "pay#0", "child", "kid", detached).ID
	f.goOn(c)
	c = f.claimOne("parent", id)
	f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
	f.goOn(c)
	k := f.claimOne("child", kid)
	grand := f.callTo(k, "ship#0", "grandchild", "grand", detached).ID
	f.wait(time.Second)
	kept := func(when string) {
		t.Helper()
		f.wait(time.Second)
		if n := f.prune(10); n != 0 {
			t.Fatalf("%s: pruned %d runs, want none", when, n)
		}
		past := f.history(id)
		if len(past) < 2 || past[0].Pruned != nil || len(past[0].Children) != 1 || past[1].Pruned == nil { // a late end of the child is a third
			t.Fatalf("%s: the history is %+v, want the first generation whole and a line for the second", when, past)
		}
		f.get(kid)
	}
	kept("the child runs")
	f.done(k)
	kept("the grandchild is queued")
	f.settle(f.claimOne("grandchild", grand), journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}})
	kept("the grandchild failed")
	f.cancel("the grandchild", grand, true, nil)
	f.wait(time.Second)
	if n := f.prune(10); n != 2 {
		t.Fatalf("pruned %d runs, want the child and the grandchild, which earlier prunes passed over", n)
	}
	past := f.history(id)
	if len(past) != 2 {
		t.Fatalf("the history is %+v, want two lines: the child's late end went with its generation", past)
	}
	f.line(past[0], 1, 1, journal.PrunedStretch{Stood: true, Children: 1})
}

// oldgensLetGo: the children only a pruned generation names go in the same
// call, as runs without a parent; those the current one names stay. A key the
// run made stays with it, and starts no second run.
func oldgensLetGo(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.one("parent")
	c := f.claimOne("parent", id)
	old := f.callTo(c, "pay#0", "child", "old", nil).ID
	f.done(f.claimOne("child", old))
	f.goOn(c)
	c = f.claimOne("parent", id)
	cur := f.callTo(c, "pay#0", "child", "cur", nil).ID
	f.done(f.claimOne("child", cur))
	f.wait(time.Second)
	if n := f.prune(10); n != 1 {
		t.Fatalf("pruned %d runs, want the old generation's child", n)
	}
	if r := f.get(cur); r.Instance == "" {
		t.Fatal("the child of the generation that runs was pruned")
	}
	f.putCall(c, "pay#1", "child", "old")
	nr := f.child(c, "pay#1", "child", "old", nil)
	if cr, err := f.createOne(nr); err != nil || cr.ID != old || !cr.Pruned {
		t.Fatalf("a call for the pruned child: %+v, %v; want run %s, pruned", cr, err, old)
	}
}

// oldgensHeldAgain: a child that was let go, and is not past the window itself,
// starts again when its key is asked for, and is the parent's child once more.
func oldgensHeldAgain(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	id := f.one("parent")
	c := f.claimOne("parent", id)
	kid := f.callTo(c, "pay#0", "child", "old", func(nr *backend.NewRun) { nr.Parent.Detached = true }).ID
	f.goOn(c)
	f.wait(time.Second)
	cut := f.now()
	f.wait(time.Second)
	f.done(f.claimOne("child", kid))
	n, err := p.Prune(f.ctx, backend.PruneRequest{Before: cut, N: 10})
	f.no("prune", err)
	if past := f.history(id); n != 0 || past[0].Pruned == nil {
		t.Fatalf("pruned %d runs, the history is %+v; want no run and a line", n, past)
	}
	c = f.claimOne("parent", id)
	if cr := f.callTo(c, "pay#0", "child", "old", nil); cr.ID != kid || cr.Pruned {
		t.Fatalf("the key asked for again gives %+v, want run %s", cr, kid)
	}
	f.done(f.claimOne("child", kid))
	f.wait(time.Second)
	if n := f.prune(10); n != 0 || f.get(kid).Attempt != 2 {
		t.Fatalf("pruned %d runs: the child a call of the generation that runs started must stay", n)
	}
}

// oldgensBound: one call thins at most N runs, and its answer counts whole runs
// alone.
func oldgensBound(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	var ids []workflow.RunID
	for _, flow := range []string{"og1", "og2", "og3"} {
		id := f.one(flow)
		c := f.claimOne(flow, id)
		f.no("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
		f.goOn(c)
		ids = append(ids, id)
	}
	f.wait(time.Second)
	for want := 2; want <= 3; want++ { // 2 and then the last
		if n := f.prune(2); n != 0 {
			t.Fatalf("the answer is %d runs, want 0: no run went", n)
		}
		got := 0
		for _, id := range ids {
			if slices.ContainsFunc(f.history(id), func(s journal.Stretch) bool { return s.Pruned != nil }) {
				got++
			}
		}
		if got != want {
			t.Fatalf("%d runs have a line, want %d: a call takes 2", got, want)
		}
	}
}

// oldgensLostSignals: a child whose pruned generation took signals cannot start
// again as it ran: its call fails for good, naming the generation, and the
// child is as it was. With DropSignals nothing taken is needed.
func oldgensLostSignals(t *testing.T, h Harness) {
	for _, drop := range []bool{false, true} {
		f := newFixture(t, h)
		f.pruner()
		fam := f.family(nil)
		f.no("deliver", only(f.be.Deliver(f.ctx, fam.child, journal.Record{ID: "ev", Output: []byte(`1`)})))
		kid := f.claimOne("child", fam.child)
		took := rec("ev#0", journal.StatusDone)
		took.Kind, took.ID, took.Took = journal.KindWait, "ev", f.signals(fam.child, "ev")[0].Key
		f.no("put", f.be.Put(f.ctx, fam.child, kid.Lease, took))
		f.goOn(kid)
		f.wait(time.Second)
		f.prune(10)
		f.done(f.claimOne("child", fam.child))
		c := f.again(fam)
		cr, err := f.callAgain(c, func(nr *backend.NewRun) { nr.DropSignals = drop })
		f.no("the call made again", err)
		r := f.get(fam.child)
		if drop {
			if cr.Unstarted || r.Attempt != 2 || r.Generation != 1 {
				t.Fatalf("with DropSignals: %+v, the child at attempt %d, generation %d; want it started again", cr, r.Attempt, r.Generation)
			}
			continue
		}
		if !cr.Unstarted || r.Attempt != 1 || r.Status != journal.RunDone {
			t.Fatalf("%+v, the child %s at attempt %d; want no start and the child as it was", cr, r.Status, r.Attempt)
		}
		if _, err := f.callAgain(c, func(nr *backend.NewRun) { nr.DropSignals = true }); err != nil || f.get(fam.child).Attempt != 1 {
			t.Fatalf("the call was answered, and asked again it started the child after all (%v)", err)
		}
		if e := f.endOf(fam, c); e.Code != "notfound" || e.Definite {
			t.Fatalf("the call ended %+v, want notfound and not a definite no", e)
		}
	}
}
