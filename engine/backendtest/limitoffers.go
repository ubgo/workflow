package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/a-lifted-cap-frees-every-waiter", limitsLifted)
	register("limits/a-moved-run-leaves-its-offer", limitsMovedOffer)
	register("limits/a-run-an-operator-holds-is-offered-nothing", limitsHeldWaiter)
	register("limits/a-run-whose-operator-died-comes-back", limitsDeadOperator)
	register("limits/a-run-that-kills-each-worker-lets-others-pass", limitsKiller)
	register("limits/a-taken-slot-is-offered-to-no-other-flow", limitsOtherFlow)
}

// behind makes a holder of the key's one slot and one waiter for it per flow
// named, in that order.
func (f *fixture) behind(key journal.LimitKey, flows ...string) (holder backend.Claimed, waiters []workflow.RunID) {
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
	f.no("lift the limit", lim.SetLimit(f.ctx, key.Key, backend.NoLimit))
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
	m, ok := f.be.(backend.Mover)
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

// limitsDeadOperator: an operator's command opens a queued run and dies, and once
// that lease is over the run beside it is refused for the full key. Both run when
// the slot is free: nobody was told of the first, so nothing else brings it back.
func limitsDeadOperator(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.fake()
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	first := newRun("job", "")
	first.Limits = []journal.LimitKey{key}
	beside := f.create(first)[0]
	f.wait(time.Millisecond)
	second := newRun("job", "")
	second.Limits = []journal.LimitKey{key}
	opened := f.create(second)[0]
	f.operator(opened)
	f.wait(time.Hour)
	holder := f.claimOne("holder", f.one("holder"))
	if !f.admit(holder, nil, key) {
		t.Fatal("the first run was refused")
	}
	cs := f.claim("n1", 1, "job")
	if len(cs) != 1 || cs[0].Row.ID != beside || f.admit(cs[0], nil, key) {
		t.Fatalf("a claim took %d runs, want the one no operator held, refused", len(cs))
	}
	f.done(holder)
	ran := map[workflow.RunID]bool{}
	for range 4 {
		for _, c := range f.claim("n1", 10, "job") {
			if f.admit(c, nil, key) {
				f.done(c)
				ran[c.Row.ID] = true
			}
		}
	}
	if !ran[beside] || !ran[opened] {
		t.Fatalf("beside a free slot the run ran: %v, the one an operator had opened: %v", ran[beside], ran[opened])
	}
}

// limitsKiller: a run ends each worker that claims it before its admission. It
// takes no try by that, so it never fails; the next waiter gets the slot.
func limitsKiller(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.fake()
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder, waiters := f.behind(key, "job", "job")
	f.done(holder)
	f.claimOne("job", waiters[0])
	f.wait(f.lease + time.Second)
	f.claimOne("job", waiters[0]) // the second worker it ends
	next := f.claimOne("job", waiters[1])
	if !f.admit(next, nil, key) {
		t.Fatal("the next waiter was refused beside a free slot")
	}
}
