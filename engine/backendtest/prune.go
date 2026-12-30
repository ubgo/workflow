package backendtest

import (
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
