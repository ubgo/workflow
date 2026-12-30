package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/a-lifted-cap-frees-every-waiter", limitsLifted)
	register("limits/a-moved-run-leaves-its-offer", limitsMovedOffer)
	register("limits/a-run-an-operator-holds-is-offered-nothing", limitsHeldWaiter)
	register("limits/a-taken-slot-is-offered-to-no-other-flow", limitsOtherFlow)
}

// behind makes a holder of the key's one slot and one waiter for it per flow
// named, in that order.
func (f *fixture) behind(key journal.LimitKey, flows ...string) (holder engine.Claimed, waiters []workflow.RunID) {
	f.t.Helper()
	holder = f.claimOne("holder", f.one("holder"))
	if !f.admit(holder, nil, key) {
		f.t.Fatal("the first run was refused")
	}
	for _, flow := range flows {
		r := newRun(flow, "")
		r.Limits = []journal.LimitKey{key}
		waiters = append(waiters, f.create(r)...)
		f.wait(time.Millisecond)
	}
	for cs := f.claim("n1", 100, flows...); len(cs) > 0; cs = f.claim("n1", 100, flows...) {
		for _, c := range cs {
			if f.admit(c, nil, key) {
				f.t.Fatal("a run was admitted past a full limit")
			}
		}
	}
	return holder, waiters
}

// limitsLifted: "no limit" starts every run that waits for the key, however many
// there are, although none of those started before them ends.
func limitsLifted(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	flows := make([]string, 300)
	for i := range flows {
		flows[i] = "job"
	}
	f.behind(key, flows...)
	f.no("lift the limit", lim.SetLimit(f.ctx, key.Key, engine.NoLimit))
	started := 0
	for cs := f.claim("n1", 100, "job"); len(cs) > 0; cs = f.claim("n1", 100, "job") {
		for _, c := range cs {
			if !f.admit(c, nil, key) {
				t.Fatal("a run was refused under no limit")
			}
			started++
		}
	}
	if started != len(flows) {
		t.Fatalf("the limit is lifted, and %d of %d waiters started", started, len(flows))
	}
}

// limitsMovedOffer: a worker takes a waiter for the free slot and dies, and the
// run is moved to another version. The slot is the next waiter's: nobody who
// serves the version the run left can take that run on.
func limitsMovedOffer(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	m, ok := f.be.(engine.Mover)
	if !ok {
		t.Skip("moves no runs")
	}
	holder, waiters := f.behind(journal.LimitKey{Key: "acct:7", Max: 1}, "job", "job")
	f.done(holder)
	f.claimOne("job", waiters[0])
	f.no("move", m.Move(f.ctx, waiters[0], 2))
	f.claimOne("job", waiters[1])
}

// limitsHeldWaiter: an operator's command holds the first waiter while the slot
// becomes free: the next one gets it. When the operator dies, the run is due at
// the end of that lease, as any other it held.
func limitsHeldWaiter(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.fake()
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder, waiters := f.behind(key, "job")
	urgent := newRun("job", "")
	urgent.Priority, urgent.Limits = 5, []journal.LimitKey{key}
	first := f.create(urgent)[0]
	if f.admit(f.claimOne("job", first), nil, key) {
		t.Fatal("a run was admitted past a full limit")
	}
	f.operator(first)
	f.done(holder)
	next := f.claimOne("job", waiters[0])
	if !f.admit(next, nil, key) {
		t.Fatal("the waiter was refused beside a free slot")
	}
	f.done(next)
	if cs := f.claim("n1", 10, "job"); len(cs) != 0 {
		t.Fatal("a run an operator holds was claimed")
	}
	f.wait(time.Hour)
	f.claimOne("job", first)
}

// limitsOtherFlow: a free slot of a key several flows share is offered to the
// first waiter of each. Once one of them has it, no other is claimed for it.
func limitsOtherFlow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	flows := []string{"job-a", "job-b", "job-c"}
	holder, waiters := f.behind(key, flows...)
	f.done(holder)
	cs := f.claim("n1", 1, flows...)
	if len(cs) != 1 || cs[0].Row.ID != waiters[0] {
		t.Fatalf("a claim took %d runs, want the first waiter", len(cs))
	}
	if !f.admit(cs[0], nil, key) {
		t.Fatal("the waiter was refused beside a free slot")
	}
	if cs := f.claim("n1", 10, flows...); len(cs) != 0 {
		t.Fatalf("the slot is taken, and %d waiters of other flows were claimed for it", len(cs))
	}
	f.done(cs[0])
	if cs := f.claim("n1", 1, flows...); len(cs) != 1 || cs[0].Row.ID != waiters[1] {
		t.Fatalf("a claim took %d runs, want the next waiter", len(cs))
	}
}
