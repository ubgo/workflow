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
	clk   clock.Clock
	real  bool
	lease time.Duration // the lease of every claim
}

func newFixture(t *testing.T, h Harness) *fixture {
	t.Helper()
	be, c := newBackend(t, h)
	return &fixture{t: t, ctx: context.Background(), be: be, clk: c, real: h.RealClock, lease: 30 * time.Second}
}

// newExpiring is newFixture for a case that waits a lease out: on a real
// clock its claims get a short one, and every other case keeps a lease no
// slow machine runs out of.
func newExpiring(t *testing.T, h Harness) *fixture {
	t.Helper()
	f := newFixture(t, h)
	f.expiring()
	return f
}

// expiring gives the claims from here on newExpiring's lease.
func (f *fixture) expiring() {
	if f.real {
		f.lease = 1500 * time.Millisecond
	}
}

// fake skips the case on a backend that reads its own clock: it jumps past
// what nobody waits for in a test.
func (f *fixture) fake() {
	f.t.Helper()
	if f.real {
		f.t.Skip("needs a fake clock")
	}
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

// no fails the case on an error.
func (f *fixture) no(what string, err error) {
	f.t.Helper()
	if err != nil {
		f.t.Fatalf("%s: %v", what, err)
	}
}

// need skips the case on a backend without the ability.
func (f *fixture) need(c backend.Capability) {
	f.t.Helper()
	if !backend.Has(f.be, c) {
		f.t.Skipf("the backend has no %s", c)
	}
}

// wait lets d pass on the backend's clock.
func (f *fixture) wait(d time.Duration) {
	if fc, ok := f.clk.(*clock.Fake); ok {
		fc.Advance(d)
		return
	}
	time.Sleep(d) // the backend reads a clock of its own, which only time moves
}

// poll waits on the wall clock until cond holds: what it waits for is done by
// an engine's workers.
func poll(t *testing.T, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	if !within(limit, cond) {
		t.Fatalf("still not so after %s: %s", limit, what)
	}
}

// within is poll for a goroutine that may not end the test: it reports whether
// cond held before limit was over. cond is asked often, so it does little: it
// reads a counter, or one run, or claims one. For more there is withinEvery.
func within(limit time.Duration, cond func() bool) bool {
	return withinEvery(limit, 2*time.Millisecond, cond)
}

// withinEvery is within with pause between two looks. The pause is what keeps
// every wait here from spinning.
func withinEvery(limit, pause time.Duration, cond func() bool) bool {
	for end := time.Now().Add(limit); !cond(); time.Sleep(pause) {
		if time.Now().After(end) {
			return false
		}
	}
	return true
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

// newRun is a run of a flow pinned to version 1, keyed when key is not "".
func newRun(flow, key string) backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: flow, Key: key, Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:" + flow + "/" + key, Codec: "json", KeyHash: "sha256", Version: 1}
}

// create creates the runs and returns their ids.
func (f *fixture) create(runs ...backend.NewRun) []workflow.RunID {
	f.t.Helper()
	cs, err := f.be.Create(f.ctx, runs...)
	if err != nil {
		f.t.Fatalf("create: %v", err)
	}
	ids := make([]workflow.RunID, len(cs))
	for i, c := range cs {
		ids[i] = c.ID
	}
	return ids
}

// one creates one run of flow and returns its id.
func (f *fixture) one(flow string) workflow.RunID {
	f.t.Helper()
	return f.create(newRun(flow, ""))[0]
}

// request is a claim of node for version 1 of the flows.
func (f *fixture) request(node string, max int, flows ...string) backend.ClaimRequest {
	fl := map[string]backend.ServedFlow{}
	for _, name := range flows {
		fl[name] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1}}}
	}
	return backend.ClaimRequest{Node: node, Flows: fl, Max: max, Lease: f.lease, Holds: []string{"codec:json"}, LiveWithin: time.Minute}
}

// claim claims up to max runs of the flows.
func (f *fixture) claim(node string, max int, flows ...string) []backend.Claimed {
	f.t.Helper()
	cs, _, err := f.be.Claim(f.ctx, f.request(node, max, flows...))
	if err != nil {
		f.t.Fatalf("claim: %v", err)
	}
	return cs
}

// claimOne claims the one due run of flow, which must be id.
func (f *fixture) claimOne(flow string, id workflow.RunID) backend.Claimed {
	f.t.Helper()
	cs := f.claim("n1", 10, flow)
	if len(cs) != 1 || cs[0].Row.ID != id {
		f.t.Fatalf("claim of %s took %d runs, want run %s alone", flow, len(cs), id)
	}
	return cs[0]
}

// settle settles a pass and fails the case on an error.
func (f *fixture) settle(c backend.Claimed, s journal.Settlement) {
	f.t.Helper()
	s.Run = c.Row.ID
	if _, err := f.be.Settle(f.ctx, c.Lease, s); err != nil {
		f.t.Fatalf("settle %s: %v", s.Status, err)
	}
}

// get reads a run's row.
func (f *fixture) get(id workflow.RunID) backend.RunRow {
	f.t.Helper()
	r, err := f.be.Get(f.ctx, workflow.RunRef{ID: id})
	if err != nil {
		f.t.Fatalf("get %s: %v", id, err)
	}
	return r
}

// status fails the case unless the run is in want.
func (f *fixture) status(id workflow.RunID, want workflow.RunStatus) {
	f.t.Helper()
	if got := f.get(id).Status; got != want {
		f.t.Fatalf("run %s is %s, want %s", id, got, want)
	}
}

// lost fails the case unless err is ErrLeaseLost.
func (f *fixture) lost(what string, err error) {
	f.t.Helper()
	if !errors.Is(err, journal.ErrLeaseLost) {
		f.t.Fatalf("%s under a stale lease: %v, want ErrLeaseLost", what, err)
	}
}

// rec is a record of a Run call at key.
func rec(key string, s journal.Status) journal.Record {
	return journal.Record{Key: key, ID: key, Kind: journal.KindRun, Status: s, Attempt: 1}
}
