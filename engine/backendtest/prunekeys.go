package backendtest

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("prune/kept-key-remembers-its-input", pruneKeptInput)
	register("prune/a-kept-key-is-forgotten-in-time", pruneForgetsKeys)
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
		_, err := p.Prune(f.ctx, engine.PruneRequest{Before: f.now(), KeysBefore: keys, N: 10})
		f.no("prune", err)
		if c, err := f.createOne(newRun("pf", "invoice-9")); err != nil || c.ID != id || !c.Pruned {
			t.Fatalf("with KeysBefore %v the key names %+v, %v; want run %s, pruned", keys, c, err, id)
		}
	}
	_, err := p.Prune(f.ctx, engine.PruneRequest{Before: f.now(), KeysBefore: f.now(), N: 10})
	f.no("prune", err)
	if c, err := f.createOne(newRun("pf", "invoice-9")); err != nil || c.Existing {
		t.Fatalf("a start of a forgotten key: %+v, %v; want a new run", c, err)
	}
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
		if n, err := p.Prune(f.ctx, engine.PruneRequest{Before: cut, N: 2}); err != nil || n != want {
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
