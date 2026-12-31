package backendtest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// fixture is one case's backend, clock and helpers that drive it as the
// engine would, call by call.
type fixture struct {
	t     *testing.T
	ctx   context.Context
	be    backend.Backend
	clk   *clock.Fake   // the backend reads it too
	lease time.Duration // the lease of every claim
	news  broadcast     // tells of each notice of the engines a case gave observe
}

func newFixture(t *testing.T, h Harness) *fixture {
	t.Helper()
	be, c := newBackend(t, h)
	return &fixture{t: t, ctx: context.Background(), be: be, clk: c, lease: 30 * time.Second}
}

// need skips the case on a backend without the ability.
func (f *fixture) need(c backend.Capability) {
	f.t.Helper()
	if !backend.Has(f.be, c) {
		f.t.Skipf("the backend has no %s", c)
	}
}

// ability is the backend as the interface T, which the ability c names. On a
// backend without c the case is skipped.
func ability[T any](f *fixture, c backend.Capability) T {
	f.t.Helper()
	f.need(c)
	return f.be.(T)
}

func (f *fixture) viewer() backend.Viewer {
	f.t.Helper()
	return ability[backend.Viewer](f, backend.CapView)
}

func (f *fixture) querier() backend.Querier {
	f.t.Helper()
	return ability[backend.Querier](f, backend.CapQuery)
}

func (f *fixture) lister() backend.Lister {
	f.t.Helper()
	return ability[backend.Lister](f, backend.CapLive)
}

func (f *fixture) mover() backend.Mover {
	f.t.Helper()
	return ability[backend.Mover](f, backend.CapMove)
}

func (f *fixture) bulkMover() backend.BulkMover {
	f.t.Helper()
	return ability[backend.BulkMover](f, backend.CapMoveMatching)
}

func (f *fixture) versioner() backend.FlowVersioner {
	f.t.Helper()
	return ability[backend.FlowVersioner](f, backend.CapFlowVersions)
}

func (f *fixture) limiter() backend.Limiter {
	f.t.Helper()
	return ability[backend.Limiter](f, backend.CapLimits)
}

func (f *fixture) pauser() backend.Pauser {
	f.t.Helper()
	return ability[backend.Pauser](f, backend.CapPause)
}

func (f *fixture) pruner() backend.Pruner {
	f.t.Helper()
	return ability[backend.Pruner](f, backend.CapPrune)
}

func (f *fixture) scheduler() backend.Scheduler {
	f.t.Helper()
	return ability[backend.Scheduler](f, backend.CapSchedules)
}

func (f *fixture) keeper() backend.NodeKeeper {
	f.t.Helper()
	return ability[backend.NodeKeeper](f, backend.CapNodes)
}

// now is the backend's clock.
func (f *fixture) now() time.Time {
	f.t.Helper()
	t, err := f.be.Now(f.ctx)
	if err != nil {
		f.t.Fatalf("now: %v", err)
	}
	return t
}

// wait lets d pass on the backend's clock.
func (f *fixture) wait(d time.Duration) { f.clk.Advance(d) }

// noErr fails the case on an error.
func (f *fixture) noErr(what string, err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatalf("%s: %v", what, err)
	}
}

// wantErr fails the case unless err matches want.
func (f *fixture) wantErr(what string, err, want error) {
	f.t.Helper()
	if !errors.Is(err, want) {
		f.t.Fatalf("%s: %v, want %v", what, err, want)
	}
}

// errOf drops the status changes a write answered.
func errOf(_ []journal.Change, err error) error { return err }

// wantLeaseLost fails the case unless err is ErrLeaseLost.
func (f *fixture) wantLeaseLost(what string, err error) {
	f.t.Helper()
	if !errors.Is(err, journal.ErrLeaseLost) {
		f.t.Fatalf("%s under a stale lease: %v, want ErrLeaseLost", what, err)
	}
}

// fact is one thing a case reads, by name.
type fact struct {
	what string
	ok   bool
}

// check fails the case for each check that is false.
func (f *fixture) check(in string, got any, checks ...fact) {
	f.t.Helper()
	for _, c := range checks {
		if !c.ok {
			f.t.Errorf("%s: wrong %s in %+v", in, c.what, got)
		}
	}
	if f.t.Failed() {
		f.t.FailNow()
	}
}

// changesMatch runs a write and holds its answer to the one rule of design 6.2.2: it
// names each of the runs whose status the write changed, once, with the status
// before and after, and no other. What changed is read from the rows, never
// from the answer. A run the write started a pass of is not named.
func (f *fixture) changesMatch(write func() ([]journal.Change, error), runs ...workflow.RunID) {
	f.t.Helper()
	was := map[workflow.RunID]workflow.RunStatus{}
	for _, id := range runs {
		was[id] = f.get(id).Status
	}
	cs, err := write()
	f.noErr("the write", err)
	changed := 0
	for _, id := range runs {
		r := f.get(id)
		c, ok := journal.ChangeOf(cs, id)
		want := r.Status != was[id] && r.Status != journal.RunRunning
		switch {
		case ok != want:
			f.t.Errorf("run of flow %s went from %s to %s; the write answered %+v", r.Flow, was[id], r.Status, cs)
		case !ok:
		case c.Was != was[id] || c.Status != r.Status || c.Flow != r.Flow || c.Version != r.Pin || c.Instance != r.Instance ||
			c.Generation != r.Generation || c.Attempt != r.Attempt || c.Next != "":
			f.t.Errorf("the change %+v is not that of the row %+v", c, r)
		}
		if want {
			changed++
		}
	}
	if changed == 0 {
		f.t.Errorf("the write changed none of the runs: the case shows nothing")
	}
	if len(cs) != changed {
		f.t.Errorf("%d changes for %d runs: %+v", len(cs), changed, cs)
	}
}

// observe is the Observer of a case's engines: reach waits for what it tells.
func (f *fixture) observe(journal.Observed) { f.news.tell() }

// reach waits until each run has the status. An engine that f.observe hears
// drives them.
func (f *fixture) reach(want workflow.RunStatus, refs ...workflow.RunRef) {
	f.t.Helper()
	for _, ref := range refs {
		f.news.until(f.t, 20*time.Second, "run "+ref.Flow+" is "+string(want)+" (runs wait for each other)", func() bool {
			row, err := f.be.Get(f.ctx, ref)
			f.noErr("get", err)
			return row.Status == want
		})
	}
}

// broadcast tells whoever waits that something changed.
type broadcast struct {
	mu sync.Mutex
	ch chan struct{} // nil: nobody waits
}

// next is closed at the next tell.
func (b *broadcast) next() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ch == nil {
		b.ch = make(chan struct{})
	}
	return b.ch
}

func (b *broadcast) tell() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ch != nil {
		close(b.ch)
		b.ch = nil
	}
}

// within waits until cond holds, and reports whether it did before limit was over
// or ctx ended. It asks cond again at each news and at no other time, so whatever
// makes cond hold tells news after it.
func (b *broadcast) within(ctx context.Context, limit time.Duration, cond func() bool) bool {
	over := time.After(limit)
	for {
		next := b.next() // before cond looks: a change after its look is not missed
		if cond() {
			return true
		}
		select {
		case <-next:
		case <-ctx.Done():
			return false
		case <-over:
			return false
		}
	}
}

// until is within that ends the test when cond never held.
func (b *broadcast) until(t *testing.T, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	if !b.within(context.Background(), limit, cond) {
		t.Fatalf("still not so after %s: %s", limit, what)
	}
}
