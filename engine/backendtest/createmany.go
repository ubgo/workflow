package backendtest

import (
	"errors"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("create/several-runs-all-or-none", createAllOrNone)
	register("create/a-group-all-or-none", createGroupAllOrNone)
	register("create/racing-starts-of-one-key", createRace)
	register("create/one-id-is-one-run", createSameID)
}

// createSameID: a start sent again with the id of a run that is there, as
// after an answer that was lost, finds that run and leaves it as it is. With
// another input it is refused.
func createSameID(t *testing.T, h Harness) {
	f := newFixture(t, h)
	nr := newRun("id", "")
	f.create(nr)
	c := f.claimOne("id", nr.ID)
	cs, err := f.be.Create(f.ctx, nr)
	if err != nil || len(cs) != 1 || cs[0].ID != nr.ID || !cs[0].Existing || cs[0].Status != journal.RunRunning {
		t.Fatalf("the start sent again: %+v, %v; want the run %s, existing and running", cs, err, nr.ID)
	}
	other := nr
	other.Input, other.InputFP = []byte(`{"n":2}`), "sha256:other"
	_, err = f.be.Create(f.ctx, other)
	f.is("the id with another input", err, journal.ErrKeyConflict)
	f.settle(c, journal.Settlement{Status: journal.RunDone})
}

// gone fails the case when the backend has the run.
func (f *fixture) gone(what string, ref workflow.RunRef) {
	f.t.Helper()
	if r, err := f.be.Get(f.ctx, ref); !errors.Is(err, journal.ErrNotFound) {
		f.t.Fatalf("%s: %+v, %v; want ErrNotFound", what, r, err)
	}
}

// createAllOrNone: a Create of several runs is one transaction. When one of
// them is refused the call makes none, and the keys of the others are free.
func createAllOrNone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.create(newRun("am", "taken"))
	first, other := newRun("am", "first"), newRun("am", "taken")
	other.Input, other.InputFP = []byte(`{"n":2}`), "sha256:other"
	last := newRun("am", "last")
	cs, err := f.be.Create(f.ctx, first, other, last)
	f.is("a create whose second run is refused", err, journal.ErrKeyConflict)
	if len(cs) != 0 {
		t.Fatalf("a refused create answered %+v, want nothing", cs)
	}
	f.gone("the run before the refused one", workflow.RunRef{ID: first.ID})
	f.gone("its key", workflow.RunRef{Flow: "am", Key: "first"})
	f.gone("the run after the refused one", workflow.RunRef{ID: last.ID})
	cs, err = f.be.Create(f.ctx, first, last)
	if err != nil || len(cs) != 2 || cs[0].ID != first.ID || cs[0].Existing || cs[1].ID != last.ID || cs[1].Existing {
		t.Fatalf("the create made again without the refused run: %+v, %v; want both runs, new", cs, err)
	}
}

// createGroupAllOrNone: the same for the children of a Spawn. A refused
// create leaves nothing at the parent, so the Spawn made again starts every
// child, and the group closes once each has ended.
func createGroupAllOrNone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	p := f.one("parent")
	pc := f.claimOne("parent", p)
	f.no("put the spawn", f.be.Put(f.ctx, p, pc.Lease, journal.Record{Key: "kids#0", ID: "kids", Kind: journal.KindSpawn, Action: "child",
		Status: journal.StatusWaiting, Attempt: 1}))
	full := journal.LimitKey{Key: "am:full", Max: 0, SkipWhenFull: true}
	kid := func(i int, key string, limits ...journal.LimitKey) backend.NewRun {
		return f.child(pc, "kids#0", "child", key, func(nr *backend.NewRun) {
			nr.Parent.Index, nr.Parent.Size, nr.Limits = i, 2, limits
		})
	}
	_, err := f.be.Create(f.ctx, kid(0, "k0"), kid(1, "k1", full))
	f.is("a group whose second child is refused", err, workflow.ErrSkipped)
	f.gone("the first child", workflow.RunRef{Flow: "child", Key: "k0"})
	cs, err := f.be.Create(f.ctx, kid(0, "k0"), kid(1, "k1"))
	if err != nil || len(cs) != 2 || cs[0].Existing || cs[1].Existing {
		t.Fatalf("the group made again: %+v, %v; want two new children", cs, err)
	}
	f.settle(pc, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindWait, Key: "all#0", Signal: address(pc, "kids#0").GroupSignal()}}})
	kids := f.claim("n1", 10, "child")
	if len(kids) != 2 {
		t.Fatalf("claim took %d children, want 2", len(kids))
	}
	f.done(kids[0])
	f.status(p, journal.RunWaiting)
	f.done(kids[1])
	f.status(p, journal.RunQueued)
	if n := len(f.signals(p, address(pc, "kids#0").GroupSignal())); n != 1 {
		t.Fatalf("the parent holds %d Done signals, want 1", n)
	}
}

// createRace: starts of one key that race make one run, and each start
// learns its id: the key is judged in the write that makes the run.
func createRace(t *testing.T, h Harness) {
	f := newFixture(t, h)
	const starts = 32
	var mu sync.Mutex
	var wg sync.WaitGroup
	made, named := 0, map[workflow.RunID]bool{}
	start := make(chan struct{})
	for range starts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			c, err := f.createOne(newRun("rk", "order-1"))
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				t.Errorf("create: %v", err)
				return
			}
			named[c.ID] = true
			if !c.Existing {
				made++
			}
		}()
	}
	close(start)
	wg.Wait()
	if made != 1 || len(named) != 1 {
		t.Fatalf("%d racing starts of one key made %d runs and named %d, want one run", starts, made, len(named))
	}
}
