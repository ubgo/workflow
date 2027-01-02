package backendtest

import (
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Prune also thins runs that still live: a generation that ended long ago is cut
// down to one line in the history, and what it did is forgotten. The cases below
// say when that may happen and what stays.

var oldgenCases = []testCase{
	{"oldgens/a-live-run-keeps-a-line", oldgensLine},
	{"oldgens/a-line-for-each-attempt", oldgensAttempts},
	{"oldgens/a-running-pass-notices-nothing", oldgensRunning},
	{"oldgens/not-before-the-cut-off", oldgensCutOff},
	{"oldgens/not-of-a-run-that-stopped", oldgensStopped},
	{"oldgens/not-while-a-run-below-is-not-final", oldgensBelow},
	{"oldgens/lets-its-children-go", oldgensLetGo},
	{"oldgens/a-child-asked-for-again-is-held-again", oldgensHeldAgain},
	{"oldgens/up-to-n-runs-and-not-counted", oldgensBound},
	{"oldgens/a-delivery-id-goes-with-its-generation", oldgensDelivery},
}

// wantLine fails the case unless the stretch is the one line a pruned generation
// leaves.
func (f *fixture) wantLine(s journal.Stretch, generation, attempt int, want journal.PrunedStretch) {
	f.t.Helper()
	if s.Pruned != nil { // the instance is the generation's own, which no case knows
		if s.Pruned.Instance == "" {
			f.t.Fatalf("the line of generation %d, attempt %d has no instance: %+v", generation, attempt, s.Pruned)
		}
		want.Instance = s.Pruned.Instance
	}
	if s.Pruned == nil || *s.Pruned != want || s.Generation != generation || s.Attempt != attempt || len(s.Records)+len(s.Children) != 0 {
		f.t.Fatalf("the history says %+v (pruned %+v), want the line of generation %d, attempt %d: %+v", s, s.Pruned, generation, attempt, want)
	}
}

// oldgensLine: a pruned generation leaves one line, which says whether anything
// it did still stands and whether it took signals. The generation that runs
// keeps its records, and a signal sent twice is still kept one time.
func oldgensLine(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.createRun("og")
	send := func() {
		f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: "ev", DeliveryID: "ev-1", Output: []byte(`1`)})))
	}
	send()
	c := f.claimOne("og", id)
	took := rec("ev#0", journal.StatusDone)
	took.Kind, took.ID, took.Took = journal.KindWait, "ev", f.signals(id, "ev")[0].Key
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone), took))
	f.continueAsNew(c)
	c = f.claimOne("og", id)
	read := rec("r#0", journal.StatusDone)
	read.ReadOnly = true
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, read))
	f.continueAsNew(c)
	c = f.claimOne("og", id)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("b#0", journal.StatusDone)))
	f.settle(c, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "ev#0", Signal: "ev"}}})
	send()
	f.wait(time.Second)
	before := f.get(id)
	f.prune(10)
	past := f.history(id)
	if len(past) != 2 {
		t.Fatalf("the history has %d stretches, want 2 lines", len(past))
	}
	f.wantLine(past[0], 1, 1, journal.PrunedStretch{Stood: true, Took: true, SureIfDone: true})
	f.wantLine(past[1], 2, 1, journal.PrunedStretch{})
	r := f.get(id)
	f.check("the run after the prune", r, fact{"status", r.Status == journal.RunWaiting}, fact{"generation", r.Generation == 3},
		fact{"instance", r.Instance == before.Instance && r.FirstInstance == before.FirstInstance})
	if recs := f.records(id); len(recs) != 1 || recs[0].ID != "b#0" {
		t.Fatalf("the generation that runs reads %+v, want b#0 alone", recs)
	}
}

// oldgensAttempts: each attempt made inside a generation leaves its own line.
func oldgensAttempts(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.createRun("og")
	c := f.claimOne("og", id)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusFailed)))
	f.settle(c, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}})
	f.reset(id, journal.ResetRequest{From: journal.FromStart})
	c = f.claimOne("og", id)
	read := rec("r#0", journal.StatusDone)
	read.ReadOnly, read.Attempt = true, 2
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, read))
	f.continueAsNew(c)
	f.wait(time.Second)
	f.prune(10)
	past := f.history(id)
	if len(past) != 2 {
		t.Fatalf("the history has %d stretches, want one line for each attempt", len(past))
	}
	f.wantLine(past[0], 1, 1, journal.PrunedStretch{Stood: true, Doubt: true}) // nobody knows whether a#0 happened
	f.wantLine(past[1], 1, 2, journal.PrunedStretch{})
}

// oldgensRunning: the pass that runs meanwhile keeps its lease and its records.
func oldgensRunning(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.createRun("og")
	c := f.claimOne("og", id)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
	f.continueAsNew(c)
	c = f.claimOne("og", id)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("b#0", journal.StatusDone)))
	f.wait(time.Second)
	f.prune(10)
	if past := f.history(id); len(past) != 1 || past[0].Pruned == nil {
		t.Fatalf("the history of a running run is %+v, want one line", past)
	}
	f.noErr("put after the prune", f.be.Put(f.ctx, id, c.Lease, rec("c#0", journal.StatusDone)))
	if recs := f.records(id); len(recs) != 2 {
		t.Fatalf("the pass has %+v, want b#0 and c#0", recs)
	}
	f.done(c)
}

// oldgensCutOff: the age of a generation counts from its own end, not from the
// start of its run.
func oldgensCutOff(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	id := f.createRun("og")
	put := func() {
		c := f.claimOne("og", id)
		f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
		f.continueAsNew(c)
	}
	put()
	f.wait(time.Second)
	cut := f.now()
	f.wait(time.Second)
	put()
	_, err := p.Prune(f.ctx, backend.PruneRequest{Before: cut, N: 10})
	f.noErr("prune", err)
	past := f.history(id)
	if len(past) != 2 || past[0].Pruned == nil || past[1].Pruned != nil || len(past[1].Records) != 1 {
		t.Fatalf("the history is %+v, want a line for the generation that ended before the cut-off and all of the other", past)
	}
}

// oldgensStopped: a run that stopped loses no generation: a failed one can still
// be reset, and one that ended is deleted as a whole.
func oldgensStopped(t *testing.T, h Harness) {
	for _, end := range []journal.Settlement{
		{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}},
		{Status: journal.RunChanged, Err: &journal.SavedError{Msg: "changed"}},
	} {
		f := newFixture(t, h)
		f.pruner()
		id := f.createRun("og")
		c := f.claimOne("og", id)
		f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
		f.continueAsNew(c)
		f.settle(f.claimOne("og", id), end)
		f.wait(time.Second)
		f.prune(10)
		if past := f.history(id); len(past) == 0 || past[0].Pruned != nil || len(past[0].Records) != 1 {
			t.Fatalf("the history of a %s run is %+v, want all of it", end.Status, past)
		}
	}
}

// oldgensBelow: a generation stays while a run below it, at any depth, may still
// act or be reset. The generation after it does not wait for that.
func oldgensBelow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.createRun("parent")
	c := f.claimOne("parent", id)
	kid := f.callTo(c, "pay#0", "child", "kid", detached).ID
	f.continueAsNew(c)
	c = f.claimOne("parent", id)
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
	f.continueAsNew(c)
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
	f.wantLine(past[0], 1, 1, journal.PrunedStretch{Stood: true, Children: 1, Doubt: true}) // its call never got the child's end
}

// oldgensLetGo: the children that only a pruned generation names are let go in
// the same call: the parent keeps them from a prune no longer. Those the current generation
// names stay. A key the run made stays with it and starts no second run.
func oldgensLetGo(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.createRun("parent")
	c := f.claimOne("parent", id)
	old := f.callTo(c, "pay#0", "child", "old", nil).ID
	f.done(f.claimOne("child", old))
	f.continueAsNew(c)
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
	if cr, err := f.tryCreate(nr); err != nil || cr.ID != old || !cr.Pruned {
		t.Fatalf("a call for the pruned child: %+v, %v; want run %s, pruned", cr, err, old)
	}
}

// oldgensHeldAgain: a child that was let go, and is not yet old enough to be
// pruned itself, starts again when its key is asked for, and is then a child of
// the parent as before.
func oldgensHeldAgain(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	id := f.createRun("parent")
	c := f.claimOne("parent", id)
	kid := f.callTo(c, "pay#0", "child", "old", func(nr *backend.NewRun) { nr.Parent.Detached = true }).ID
	f.continueAsNew(c)
	f.wait(time.Second)
	cut := f.now()
	f.wait(time.Second)
	f.done(f.claimOne("child", kid))
	n, err := p.Prune(f.ctx, backend.PruneRequest{Before: cut, N: 10})
	f.noErr("prune", err)
	if past := f.history(id); n != 0 || len(past) == 0 || past[0].Pruned == nil {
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

// oldgensDelivery: a delivery id is a repeat in each generation after the one it
// arrived in, until the generation that took its signal is pruned. The id of a
// signal that no wait took stays with the signal.
func oldgensDelivery(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.createRun("og")
	send := func(name string) {
		f.noErr("deliver", errOf(f.be.Deliver(f.ctx, id, journal.Record{ID: name, DeliveryID: name + "-1", Output: []byte(`1`)})))
	}
	kept := func(when string, taken, open int) {
		t.Helper()
		send("taken")
		send("open")
		if a, b := len(f.signals(id, "taken")), len(f.signals(id, "open")); a != taken || b != open {
			t.Fatalf("%s: sent again, the run keeps %d and %d signals, want %d of the one that was taken and %d of the other", when, a, b, taken, open)
		}
	}
	kept("in the first generation", 1, 1)
	c := f.claimOne("og", id)
	took := rec("taken#0", journal.StatusDone)
	took.Kind, took.ID, took.Took = journal.KindWait, "taken", f.signals(id, "taken")[0].Key
	f.noErr("put", f.be.Put(f.ctx, id, c.Lease, took))
	f.continueAsNew(c)
	kept("in the second generation", 0, 1)
	f.wait(time.Second)
	f.prune(10)
	kept("after the prune of the first", 1, 1)
	kept("and once more", 1, 1)
}

// oldgensBound: one call thins at most N runs, and its answer counts only the
// runs it deleted whole.
func oldgensBound(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	var ids []workflow.RunID
	for _, flow := range []string{"og1", "og2", "og3"} {
		id := f.createRun(flow)
		c := f.claimOne(flow, id)
		f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("a#0", journal.StatusDone)))
		f.continueAsNew(c)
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
