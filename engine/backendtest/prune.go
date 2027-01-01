package backendtest

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var pruneCases = []testCase{
	{"prune/ended-runs-and-kept-keys", pruneEnded},
	{"prune/never-a-child-a-live-run-points-at", pruneChild},
	{"prune/kept-key-remembers-its-input", pruneKeptInput},
	{"prune/a-kept-key-is-forgotten-in-time", pruneForgetsKeys},
	{"prune/a-tree-goes-from-its-root", pruneTree},
	{"prune/an-undo-stays-with-the-run-it-undid", pruneUndo},
	{"prune/a-made-runs-key-outlives-its-maker", pruneMadeKey},
	{"prune/a-run-ages-from-its-last-undo", pruneAfterUndo},
	{"prune/up-to-n-ended-before-the-cut-off", pruneCutOff},
	{"prune/a-run-an-operator-holds-stays", pruneHeld},
	{"prune/a-limit-key-goes-with-its-last-run", pruneLimitKeys},
}

// pruneEnded: Prune deletes final runs that ended before the time, leaves
// live ones, and a kept key still names its pruned run's final status.
func pruneEnded(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	kept := newRun("pr", "invoice-9")
	kept.KeepKey = true
	k := f.create(kept)[0]
	f.done(f.claimOne("pr", k))
	live := f.createRun("pr")
	f.wait(time.Second)
	if n := f.prune(10); n != 1 {
		t.Fatalf("pruned %d runs, want the done one", n)
	}
	f.wantStatus(live, journal.RunQueued)
	again := newRun("pr", "invoice-9")
	cs, err := f.be.Create(f.ctx, again)
	if err != nil {
		t.Fatal(err)
	}
	if c := cs[0]; c.ID != k || !c.Existing || !c.Pruned || c.Status != journal.RunDone {
		t.Fatalf("create on a pruned kept key: %+v, want run %s pruned done", c, k)
	}
	if n := f.prune(10); n != 0 {
		t.Fatalf("a second prune deleted %d runs", n)
	}
}

// pruneChild: a done child whose parent still waits on it is kept.
func pruneChild(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	p := f.createRun("parent")
	pc := f.claimOne("parent", p)
	call := journal.Record{Key: "pay#0", ID: "pay", Kind: journal.KindCall, Action: "child", Status: journal.StatusRunning, Attempt: pc.Row.Attempt}
	if err := f.be.Put(f.ctx, p, pc.Lease, call); err != nil {
		t.Fatal(err)
	}
	addr := journal.Address{Instance: pc.Row.Instance, Attempt: pc.Row.Attempt, Key: "pay#0"}
	child := newRun("child", "pay-child")
	child.LibraryKey = true
	child.Parent = &journal.Parent{Run: p, Address: addr.String(), Identity: "pay-child"}
	child.ParentLease, child.MadeBy = pc.Lease, p
	c := f.create(child)[0]
	f.settle(pc, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindCall, Key: "pay#0", Child: "pay-child"}}})
	f.done(f.claimOne("child", c))
	f.wait(time.Second)
	if n := f.prune(10); n != 0 {
		t.Fatalf("pruned %d runs: the done child a live parent points at must stay", n)
	}
	if r, err := f.be.Get(f.ctx, workflow.RunRef{ID: c}); err != nil || r.Instance == "" {
		t.Fatalf("the child a live parent points at was pruned: %+v, %v", r, err)
	}
	f.wantStatus(p, journal.RunQueued) // the child's end woke it
}

// pruneKeptInput: a kept key still knows the start input of its pruned run, so
// a repeat of the start is told apart from another request under the key: the
// first finds the pruned run, the second is ErrKeyConflict. The row reads as
// the id, flow, key, input fingerprint and final status.
func pruneKeptInput(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	nr := newRun("pk", "invoice-9")
	nr.KeepKey = true
	id := f.create(nr)[0]
	f.done(f.claimOne("pk", id))
	f.wait(10 * time.Millisecond)
	if n := f.prune(10); n != 1 {
		t.Fatalf("pruned %d runs, want the done one", n)
	}
	other := newRun("pk", "invoice-9")
	other.Input, other.InputFP = []byte(`{"n":2}`), "sha256:other"
	_, err := f.tryCreate(other)
	f.wantErr("a start of a pruned kept key with another input", err, journal.ErrKeyConflict)
	if c, err := f.tryCreate(newRun("pk", "invoice-9")); err != nil || c.ID != id || !c.Existing || !c.Pruned {
		t.Fatalf("a repeat of the pruned run's start: %+v, %v; want run %s, pruned", c, err, id)
	}
	for _, by := range []workflow.RunRef{{ID: id}, {Flow: "pk", Key: "invoice-9"}} {
		r, err := f.be.Get(f.ctx, by)
		f.noErr("get a pruned run", err)
		f.check("the pruned run's row", r, fact{"id", r.ID == id}, fact{"flow", r.Flow == "pk"}, fact{"key", r.Key == "invoice-9"},
			fact{"input fingerprint", r.InputFP == nr.InputFP}, fact{"status", r.Status == journal.RunDone}, fact{"instance", r.Instance == ""})
	}
}

// pruneForgetsKeys: the kept key of a pruned run names it until KeysBefore
// passes the run's end; then the key is free.
func pruneForgetsKeys(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	nr := newRun("pf", "invoice-9")
	nr.KeepKey = true
	id := f.create(nr)[0]
	before := f.now()
	f.wait(10 * time.Millisecond)
	f.done(f.claimOne("pf", id))
	f.wait(10 * time.Millisecond)
	for _, keys := range []time.Time{{}, before} {
		_, err := p.Prune(f.ctx, backend.PruneRequest{Before: f.now(), KeysBefore: keys, N: 10})
		f.noErr("prune", err)
		if c, err := f.tryCreate(newRun("pf", "invoice-9")); err != nil || c.ID != id || !c.Pruned {
			t.Fatalf("with KeysBefore %v the key names %+v, %v; want run %s, pruned", keys, c, err, id)
		}
	}
	_, err := p.Prune(f.ctx, backend.PruneRequest{Before: f.now(), KeysBefore: f.now(), N: 10})
	f.noErr("prune", err)
	if c, err := f.tryCreate(newRun("pf", "invoice-9")); err != nil || c.Existing {
		t.Fatalf("a start of a forgotten key: %+v, %v; want a new run", c, err)
	}
}

// pruneTree: a child is kept while its parent's run exists, whatever either's
// age, since a parent that is reset asks for it again; so a parent goes first
// and its children after it.
func pruneTree(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	fam := f.family(func(nr *backend.NewRun) { nr.ID = "r_0" })
	f.done(f.claimOne("child", fam.child))
	f.wait(10 * time.Millisecond)
	f.done(f.claimOne("parent", fam.parent))
	f.wait(10 * time.Millisecond)
	if n := f.prune(1); n != 1 {
		t.Fatalf("pruned %d runs, want 1", n)
	}
	if _, err := f.be.Get(f.ctx, workflow.RunRef{ID: fam.parent}); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("the parent reads %v, want ErrNotFound: it goes first", err)
	}
	if r, err := f.be.Get(f.ctx, workflow.RunRef{ID: fam.child}); err != nil || r.Instance == "" {
		t.Fatalf("the child went before its parent: %+v, %v", r, err)
	}
	left := 0
	for range 3 {
		left += f.prune(10)
	}
	if left != 1 {
		t.Fatalf("then pruned %d runs, want the child", left)
	}
}

// pruneUndo: a run that is the undo of another one is the only note that something was
// given back. It is kept while that other run is there, so for good when that one failed,
// and goes after it.
func pruneUndo(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	failed, done := f.createRun("failed"), f.createRun("order")
	f.settle(f.claimOne("failed", failed), journal.Settlement{Status: journal.RunFailed})
	undo := func(id, of workflow.RunID) workflow.RunID {
		nr := newRun("undo", "")
		nr.ID, nr.UndoOf = id, of
		f.create(nr)
		f.done(f.claimOne("undo", id))
		return id
	}
	stays, goes := undo("r_0", failed), undo("r_1", done)
	f.wait(10 * time.Millisecond)
	f.done(f.claimOne("order", done))
	f.wait(10 * time.Millisecond)
	there := func(when string, id workflow.RunID, want bool) {
		t.Helper()
		r, err := f.be.Get(f.ctx, workflow.RunRef{ID: id})
		if err != nil && !errors.Is(err, journal.ErrNotFound) {
			t.Fatal(err)
		}
		if got := err == nil && r.Instance != ""; got != want {
			t.Fatalf("%s: run %s is there: %v, want %v", when, id, got, want)
		}
	}
	if n := f.prune(1); n != 1 {
		t.Fatalf("pruned %d runs, want 1", n)
	}
	there("after the first prune", done, false)
	there("after the first prune", goes, true)
	left := 0
	for range 3 {
		left += f.prune(10)
	}
	if left != 1 {
		t.Fatalf("then pruned %d runs, want the undo of the run that is gone", left)
	}
	there("in the end", goes, false)
	there("in the end", failed, true)
	there("in the end", stays, true)
}

// pruneAfterUndo: an undo that failed halfway needs its run to give back the rest, so the age
// of a run counts from the last undo that began on it. So it does for a child that no run
// above keeps any more.
func pruneAfterUndo(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p, st := f.pruner(), f.inline(h)
	undoBegins := func(id workflow.RunID) {
		t.Helper()
		b, err := st.Begin(f.ctx, journal.BeginRequest{Run: id, Operator: true, Undone: &journal.UndoMark{Whole: true}})
		if err != nil || b.Lease != (journal.Lease{}) {
			t.Fatalf("an undo of run %s began: %+v, %v; want no lease", id, b, err)
		}
	}
	prune := func(when string, before time.Time, want int) {
		t.Helper()
		for i := range 2 { // the second one finds what the first put off
			if n, err := p.Prune(f.ctx, backend.PruneRequest{Before: before, N: 10}); err != nil || n != want*(1-i) {
				t.Fatalf("%s: prune %d took %d runs, %v; want %d", when, i+1, n, err, want*(1-i))
			}
		}
	}
	later := func() time.Time { // a time with nothing just before it and nothing at it
		f.wait(time.Hour)
		now := f.now()
		f.wait(time.Hour)
		return now
	}
	order, other, parent := f.createRun("order"), f.createRun("other"), f.createRun("parent")
	f.done(f.claimOne("order", order))
	f.done(f.claimOne("other", other))
	c := f.claimOne("parent", parent)
	kid := f.callTo(c, "pay#0", "child", "old", nil).ID
	f.done(f.claimOne("child", kid))
	f.continueAsNew(c)
	ended := later()
	undoBegins(order)
	undoBegins(kid)
	prune("the undos began after that time", ended, 1)
	for _, id := range []workflow.RunID{order, kid} {
		if r := f.get(id); r.Instance == "" {
			t.Fatalf("run %s was pruned, and an undo of it has just begun", id)
		}
	}
	first := later()
	undoBegins(order)
	prune("a second undo of the order", first, 1)
	if r := f.get(order); r.Instance == "" {
		t.Fatal("the order was pruned, and a second undo of it has just begun")
	}
	prune("after the last undo", later(), 1)
}

// pruneMadeKey: the kept key of a run that another run made (a child, or a
// start made by an action) is not forgotten while the run that made it exists,
// nor before that run's own end is KeysBefore: it would be made, and pay, a
// second time.
func pruneMadeKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	maker := f.createRun("maker")
	c := f.claimOne("maker", maker)
	made := newRun("made", "start-1")
	made.LibraryKey, made.MadeBy = true, maker
	id := f.create(made)[0]
	f.done(f.claimOne("made", id))
	f.wait(10 * time.Millisecond)
	prune := func(keys time.Time) {
		t.Helper()
		_, err := p.Prune(f.ctx, backend.PruneRequest{Before: f.now(), KeysBefore: keys, N: 10})
		f.noErr("prune", err)
	}
	names := func(when string, want bool) {
		t.Helper()
		again := newRun("made", "start-1")
		again.LibraryKey, again.MadeBy = true, maker
		if got, err := f.tryCreate(again); err != nil || (got.ID == id) != want {
			t.Fatalf("%s the key names %+v, %v; still the pruned run: want %v", when, got, err, want)
		}
	}
	prune(f.now())
	names("while the run that made it lives,", true)
	between := f.now()
	f.wait(10 * time.Millisecond)
	f.done(c)
	f.wait(10 * time.Millisecond)
	prune(between)
	names("after the run that made it is gone, before its window,", true)
	prune(f.now())
	names("after the window of the run that made it,", false)
}

// pruneCutOff: Prune deletes at most n runs, only ones that ended before the
// time it is given, and never one that failed or changed: a person may still
// resume it.
func pruneCutOff(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	end := func(s workflow.RunStatus) workflow.RunID {
		id := f.createRun("pc")
		f.settle(f.claimOne("pc", id), journal.Settlement{Status: s})
		return id
	}
	old := []workflow.RunID{end(journal.RunDone), end(journal.RunCancelled), end(journal.RunDone)}
	stay := []workflow.RunID{end(journal.RunFailed), end(journal.RunChanged)}
	f.wait(10 * time.Millisecond)
	cut := f.now()
	f.wait(10 * time.Millisecond)
	stay = append(stay, end(journal.RunDone))
	for _, want := range []int{2, 1, 0} {
		if n, err := p.Prune(f.ctx, backend.PruneRequest{Before: cut, N: 2}); err != nil || n != want {
			t.Fatalf("Prune of 3 runs, 2 at a time: %d, %v; want %d", n, err, want)
		}
	}
	for _, id := range old {
		if _, err := f.be.Get(f.ctx, workflow.RunRef{ID: id}); !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("a pruned run reads %v, want ErrNotFound", err)
		}
	}
	for _, id := range stay {
		f.get(id)
	}
}

// pruneHeld: a done run that an operator took stays until the operator is through with
// it, however old it is.
func pruneHeld(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	id := f.createRun("ph")
	f.done(f.claimOne("ph", id))
	f.wait(time.Second)
	held := f.operatorLease(id)
	if n := f.prune(10); n != 0 {
		t.Fatalf("pruned %d runs: an operator holds the only one", n)
	}
	f.noErr("the operator gives it back", errOf(f.be.Settle(f.ctx, held, journal.Settlement{Run: id, Abandon: true})))
	if n := f.prune(10); n != 1 {
		t.Fatalf("pruned %d runs, want the one nobody holds any more", n)
	}
}

// pruneLimitKeys: an app may have a limit key for each of its customers, so the cap that
// code declared for a key goes with the last run that names the key. It stays while
// another run names it, and a cap that a person set stays for good.
func pruneLimitKeys(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	p := f.pruner()
	saved := func(key string) bool {
		t.Helper()
		_, l, err := lim.Holding(f.ctx, key)
		f.noErr("holding", err)
		return l.Valid()
	}
	run := func(key string) {
		t.Helper()
		k := journal.LimitKey{Key: key, Max: 1}
		nr := newRun("plk", "")
		nr.Limits = []journal.LimitKey{k}
		c := f.claimOne("plk", f.create(nr)[0])
		if !f.admit(c, nil, k) {
			t.Fatalf("a run was refused under the free key %s", key)
		}
		f.done(c)
	}
	f.noErr("set limit", lim.SetLimit(f.ctx, "set", backend.MaxRuns(3)))
	run("once")
	run("set")
	run("twice")
	f.wait(time.Second)
	cut := f.now()
	f.wait(time.Second)
	run("twice")
	if !saved("once") || !saved("twice") || !saved("set") {
		t.Fatal("no cap is saved for a key whose run was admitted")
	}
	f.wait(time.Second)
	if n, err := p.Prune(f.ctx, backend.PruneRequest{Before: cut, N: 10}); err != nil || n != 3 {
		t.Fatalf("pruned %d runs, %v; want the first three", n, err)
	}
	if saved("once") {
		t.Error("the key once is still saved, and no run names it")
	}
	if !saved("twice") {
		t.Error("the key twice is gone, and a run still names it")
	}
	if n := f.prune(10); n != 1 {
		t.Fatalf("pruned %d runs, want the last one", n)
	}
	if saved("twice") {
		t.Error("the key twice is still saved, and no run names it")
	}
	if !saved("set") {
		t.Error("the cap that a person set is gone with the run")
	}
	run("once") // a key that comes back is saved again
	if !saved("once") {
		t.Error("no cap is saved for a key that came back")
	}
}
