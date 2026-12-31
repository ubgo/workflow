package backendtest

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("prune/ended-runs-and-kept-keys", pruneEnded)
	register("prune/never-a-child-a-live-run-points-at", pruneChild)
}

func (f *fixture) pruner() backend.Pruner {
	f.t.Helper()
	f.need(backend.CapPrune)
	return f.be.(backend.Pruner)
}

func (f *fixture) prune(n int) int {
	f.t.Helper()
	now, _ := f.be.Now(f.ctx)
	got, err := f.pruner().Prune(f.ctx, backend.PruneRequest{Before: now, N: n})
	if err != nil {
		f.t.Fatal(err)
	}
	return got
}

// pruneEnded: Prune deletes final runs that ended before the time, leaves
// live ones, and a kept key still names its pruned run's final status.
func pruneEnded(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.pruner()
	kept := newRun("pr", "invoice-9")
	kept.KeepKey = true
	k := f.create(kept)[0]
	f.settle(f.claimOne("pr", k), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	live := f.one("pr")
	f.wait(time.Second)
	if n := f.prune(10); n != 1 {
		t.Fatalf("pruned %d runs, want the done one", n)
	}
	f.status(live, journal.RunQueued)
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
	p := f.one("parent")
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
	f.settle(f.claimOne("child", c), journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	f.wait(time.Second)
	if n := f.prune(10); n != 0 {
		t.Fatalf("pruned %d runs: the done child a live parent points at must stay", n)
	}
	if r, err := f.be.Get(f.ctx, workflow.RunRef{ID: c}); err != nil || r.Instance == "" {
		t.Fatalf("the child a live parent points at was pruned: %+v, %v", r, err)
	}
	f.status(p, journal.RunQueued) // the child's end woke it
}

func init() {
	register("prune/kept-key-remembers-its-input", pruneKeptInput)
	register("prune/a-kept-key-is-forgotten-in-time", pruneForgetsKeys)
	register("prune/a-tree-goes-from-its-root", pruneTree)
	register("prune/a-made-runs-key-outlives-its-maker", pruneMadeKey)
	register("prune/up-to-n-ended-before-the-cut-off", pruneCutOff)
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
	_, err := f.createOne(other)
	f.is("a start of a pruned kept key with another input", err, journal.ErrKeyConflict)
	if c, err := f.createOne(newRun("pk", "invoice-9")); err != nil || c.ID != id || !c.Existing || !c.Pruned {
		t.Fatalf("a repeat of the pruned run's start: %+v, %v; want run %s, pruned", c, err, id)
	}
	for _, by := range []workflow.RunRef{{ID: id}, {Flow: "pk", Key: "invoice-9"}} {
		r, err := f.be.Get(f.ctx, by)
		f.no("get a pruned run", err)
		f.all("the pruned run's row", r, check{"id", r.ID == id}, check{"flow", r.Flow == "pk"}, check{"key", r.Key == "invoice-9"},
			check{"input fingerprint", r.InputFP == nr.InputFP}, check{"status", r.Status == journal.RunDone}, check{"instance", r.Instance == ""})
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
		f.no("prune", err)
		if c, err := f.createOne(newRun("pf", "invoice-9")); err != nil || c.ID != id || !c.Pruned {
			t.Fatalf("with KeysBefore %v the key names %+v, %v; want run %s, pruned", keys, c, err, id)
		}
	}
	_, err := p.Prune(f.ctx, backend.PruneRequest{Before: f.now(), KeysBefore: f.now(), N: 10})
	f.no("prune", err)
	if c, err := f.createOne(newRun("pf", "invoice-9")); err != nil || c.Existing {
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

// pruneMadeKey: the kept key of a run that another run made (a child, or a
// start made by an action) is not forgotten while the run that made it exists,
// nor before that run's own end is KeysBefore: it would be made, and pay, a
// second time.
func pruneMadeKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	maker := f.one("maker")
	c := f.claimOne("maker", maker)
	made := newRun("made", "start-1")
	made.LibraryKey, made.MadeBy = true, maker
	id := f.create(made)[0]
	f.done(f.claimOne("made", id))
	f.wait(10 * time.Millisecond)
	prune := func(keys time.Time) {
		t.Helper()
		_, err := p.Prune(f.ctx, backend.PruneRequest{Before: f.now(), KeysBefore: keys, N: 10})
		f.no("prune", err)
	}
	names := func(when string, want bool) {
		t.Helper()
		again := newRun("made", "start-1")
		again.LibraryKey, again.MadeBy = true, maker
		if got, err := f.createOne(again); err != nil || (got.ID == id) != want {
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
		id := f.one("pc")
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
