package backendtest

import (
	"slices"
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

func init() {
	register("limits/a-free-slot-is-offered-once", limitsOffered)
	register("limits/a-run-that-asks-again-takes-no-offer", limitsAsker)
	register("limits/one-write-frees-two-slots", limitsTwoFreed)
	register("limits/a-cap-raised-at-admission-frees-the-others", limitsRaised)
}

// limitsOffered: a claim hands out as many of the runs that wait for a key as
// the key has free slots, and no more while those are on their way to their
// admission: each one more would only be refused, under the lock every run of the
// key needs. A run that does not take its slot leaves it to the next, also when
// its worker died.
func limitsOffered(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 2}
	var holders []backend.Claimed
	for range 2 {
		c := f.claimOne("holder", f.one("holder"))
		if !f.admit(c, nil, key) {
			t.Fatal("a run was refused beside a free slot")
		}
		holders = append(holders, c)
	}
	late := f.claimOne("late", f.one("late")) // its admission comes when a slot is offered to a waiter
	var waiters []workflow.RunID
	on := map[workflow.RunID]backend.Claimed{} // the latest claim of each
	for range 5 {
		r := newRun("job", "")
		r.Limits = []journal.LimitKey{key}
		waiters = append(waiters, f.create(r)[0])
		f.wait(time.Millisecond) // their order is their due time
	}
	for _, c := range f.claim("n1", 10, "job") {
		if f.admit(c, nil, key) {
			t.Fatal("a run was admitted past a full limit")
		}
	}
	offered := func(what string, want ...workflow.RunID) {
		t.Helper()
		cs := f.claim("n1", 10, "job")
		var got []workflow.RunID
		for _, c := range cs {
			got = append(got, c.Row.ID)
			on[c.Row.ID] = c
		}
		if len(got) != len(want) {
			t.Fatalf("%s: a claim took %d waiters %v, want %v", what, len(got), got, want)
		}
		for _, id := range want { // runs whose workers died together are due at one moment
			if !slices.Contains(got, id) {
				t.Fatalf("%s: a claim took %v, want %v", what, got, want)
			}
		}
	}
	offered("no slot is free")
	f.done(holders[0])
	offered("one slot is free", waiters[0])
	offered("its run is on the way")
	f.settle(on[waiters[0]], journal.Settlement{Status: journal.RunQueued, DueAt: f.now().Add(time.Hour)})
	offered("that run went to sleep instead", waiters[1])
	if !f.admit(on[waiters[1]], nil, key) {
		t.Fatal("the run was refused beside a free slot")
	}
	offered("the slot is taken")
	f.done(holders[1])
	if !f.admit(late, nil, key) {
		t.Fatal("a run was refused beside a free slot")
	}
	offered("a new run took the slot before the waiter it was offered to")
	f.done(late)
	offered("one slot is free again", waiters[2])
	f.done(on[waiters[1]])
	offered("a second one is, and one run is on the way", waiters[3])
	if !f.admit(on[waiters[2]], nil, key) {
		t.Fatal("the run was refused beside a free slot")
	}
	offered("one is taken, one run is on the way")
	if f.real {
		return // the leases are long, so that a slow machine ends none above
	}
	f.wait(f.lease + time.Second) // both workers are dead now
	offered("the workers died", waiters[2], waiters[3])
	f.settle(on[waiters[3]], journal.Settlement{Status: journal.RunCancelled})
	offered("a dead worker's run left its slot", waiters[4])
}

// limitsAsker: a run claimed because its time to ask again has come took no offer,
// so a slot that becomes free while it is on its way is the first waiter's.
func limitsAsker(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.fake()
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder := f.claimOne("holder", f.one("holder"))
	if !f.admit(holder, nil, key) {
		t.Fatal("the first run was refused")
	}
	first := f.claimOne("job", f.one("job"))
	f.wait(time.Millisecond)
	second := f.claimOne("job", f.one("job"))
	if f.admit(first, nil, key) {
		t.Fatal("a run was admitted past a full limit")
	}
	f.refuse(second, key, backend.MaxRuns(1), f.now().Add(time.Second))
	f.wait(2 * time.Second)
	if cs := f.claim("n1", 10, "job"); len(cs) != 1 || cs[0].Row.ID != second.Row.ID {
		t.Fatalf("a claim took %d runs, want the one whose time to ask again has come", len(cs))
	}
	f.done(holder)
	if cs := f.claim("n1", 10, "job"); len(cs) != 1 || cs[0].Row.ID != first.Row.ID {
		t.Fatalf("a claim took %d runs, want the first waiter for the free slot", len(cs))
	}
}

// limitsRaised: the run that takes the one free slot brings a higher maximum with
// it (a MaxOf answer), so the next waiters have a slot too, at once.
func limitsRaised(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder := f.claimOne("holder", f.one("holder"))
	if !f.admit(holder, nil, key) {
		t.Fatal("the first run was refused")
	}
	for range 3 {
		r := newRun("job", "")
		r.Limits = []journal.LimitKey{key}
		f.create(r)
		f.wait(time.Millisecond)
	}
	for _, c := range f.claim("n1", 10, "job") {
		if f.admit(c, nil, key) {
			t.Fatal("a run was admitted past a full limit")
		}
	}
	f.done(holder)
	cs := f.claim("n1", 10, "job")
	if len(cs) == 0 {
		t.Fatal("no waiter is due beside a free slot")
	}
	if !f.admit(cs[0], map[string]backend.Limit{key.Key: backend.MaxRuns(3)}, key) {
		t.Fatal("the run was refused beside a free slot")
	}
	if cs := f.claim("n1", 10, "job"); len(cs) != 2 {
		t.Fatalf("a claim took %d waiters, want the 2 the raised maximum has room for", len(cs))
	}
}

// limitsTwoFreed: a parent and its child both hold a slot of the key while they
// wait. The cancel that ends the two in one write frees two slots, for two waiters.
func limitsTwoFreed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 2}
	parent := f.claimOne("parent", f.one("parent"))
	if !f.admit(parent, nil, key) {
		t.Fatal("the parent was refused")
	}
	child := f.claimOne("child", f.callTo(parent, "pay#0", "child", "kid", nil).ID)
	if !f.admit(child, nil, key) {
		t.Fatal("the child was refused")
	}
	f.park(parent, "pay#0", "kid")
	f.settle(child, journal.Settlement{Status: journal.RunWaiting, Waits: []journal.Waiting{{Kind: journal.KindSignal, Key: "go"}}})
	for range 3 {
		if f.admit(f.claimOne("job", f.one("job")), nil, key) {
			t.Fatal("a run was admitted beside two that keep their slots while they wait")
		}
	}
	f.cancel("the parent", parent.Row.ID, true, nil)
	f.status(child.Row.ID, journal.RunCancelled)
	cs := f.claim("n1", 10, "job")
	if len(cs) != 2 {
		t.Fatalf("a claim took %d waiters, want 2: one write freed two slots", len(cs))
	}
	for _, c := range cs {
		if !f.admit(c, nil, key) {
			t.Fatal("a waiter was refused beside a free slot")
		}
	}
}
