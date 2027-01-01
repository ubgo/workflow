package backendtest

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var limitOfferCases = []testCase{
	{"limits/a-free-slot-is-offered-once", limitsOffered},
	{"limits/a-lifted-cap-frees-every-waiter", limitsLifted},
	{"limits/a-cap-raised-at-admission-frees-the-others", limitsRaised},
	{"limits/one-write-frees-two-slots", limitsTwoFreed},
	{"limits/a-moved-run-leaves-its-offer", limitsMovedOffer},
	{"limits/a-moved-run-takes-no-offer-of-its-new-version", limitsMovedInto},
	{"limits/a-start-is-judged-by-its-own-maximum", limitsStartMax},
	{"limits/a-start-that-raises-the-maximum-frees-the-others", limitsStartRaises},
	{"limits/a-start-after-a-maxof-answer", limitsStartMaxOf},
	{"limits/a-run-an-operator-holds-is-offered-nothing", limitsHeldWaiter},
	{"limits/a-run-whose-operator-died-comes-back", limitsDeadOperator},
	{"limits/a-run-that-kills-each-worker-lets-others-pass", limitsKiller},
	{"limits/a-taken-slot-is-offered-to-no-other-flow", limitsOtherFlow},
	{"limits/a-run-that-asks-again-takes-no-offer", limitsAsker},
}

// waitersBehind makes a run that holds the one slot of the key, and a run of
// each flow that waits for it, in that order.
func (f *fixture) waitersBehind(key journal.LimitKey, flows ...string) (holder backend.Claimed, waiters []workflow.RunID) {
	f.t.Helper()
	holder = f.claimOne("holder", f.createRun("holder"))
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

// limitsMovedInto: a claim took a run of version 1 for the free slot, and the run is
// moved to version 2 before its admission. Its offer ends there, so a run of version 2
// that waits for the key keeps the one it has.
func limitsMovedInto(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	m := f.mover()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder, waiters := f.waitersBehind(key, "job")
	v2 := backend.ServedVersion{Version: 2}
	nr := newRun("job", "")
	nr.Version = 2
	next := f.create(nr)[0]
	cs := f.claimAs("n2", "job", 10, v2)
	if len(cs) != 1 || f.admit(cs[0], nil, key) {
		t.Fatalf("a claim took %d runs of version 2, want one, refused", len(cs))
	}
	f.done(holder)
	f.claimOne("job", waiters[0])
	f.noErr("move", m.Move(f.ctx, waiters[0], 2))
	cs = f.claimAs("n2", "job", 10, v2)
	if len(cs) != 1 || cs[0].Row.ID != next {
		t.Fatalf("beside a free slot a claim took %v, want the waiter of version 2, %s", ids(cs), next)
	}
	if !f.admit(cs[0], nil, key) {
		t.Fatal("the waiter was refused beside a free slot")
	}
}

// limitsStartMax: a start with SkipWhenFull is judged by the maximum of its own code, and
// saves it with its run, also over the one that an older release brought. One that is
// refused saves none, nor does a call with it. The maximum of SetLimit stays.
func limitsStartMax(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	with := func(max int) backend.NewRun {
		nr := newRun("sm", "")
		nr.Limits = []journal.LimitKey{{Key: "acct:7", Max: max, SkipWhenFull: true}}
		return nr
	}
	saved := func(when string, want backend.Limit) {
		t.Helper()
		if _, l, err := lim.Holding(f.ctx, "acct:7"); err != nil || l != want {
			t.Errorf("%s the saved maximum is %+v, %v; want %+v", when, l, err, want)
		}
	}
	if _, err := f.be.Create(f.ctx, with(1), with(1)); !errors.Is(err, workflow.ErrSkipped) {
		t.Fatalf("two starts in one call under a maximum of 1: %v, want ErrSkipped", err)
	}
	saved("after a refused call", backend.Limit{})
	first := f.create(with(1))[0]
	saved("after a start", backend.MaxRuns(1))
	if !f.admit(f.claimOne("sm", first), nil, with(1).Limits...) {
		t.Fatal("the first run was refused")
	}
	if _, err := f.tryCreate(with(1)); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("a start under 1 beside one run: %v, want ErrSkipped", err)
	}
	_, err := f.tryCreate(with(3))
	f.noErr("a start of a release that lets 3 in, beside one run that came under 1", err)
	saved("after that start", backend.MaxRuns(3))
	if _, err := f.tryCreate(with(2)); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("a start of a release that lets 2 in, beside two runs that came under more: %v, want ErrSkipped", err)
	}
	saved("after a refused start", backend.MaxRuns(3))
	if _, err := f.be.Create(f.ctx, with(4), with(3)); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("two starts in one call beside two runs, the second under 3: %v, want ErrSkipped", err)
	}
	saved("after a refused call of two", backend.MaxRuns(3))
	f.noErr("set limit", lim.SetLimit(f.ctx, "acct:7", backend.MaxRuns(2)))
	if _, err := f.tryCreate(with(9)); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("a start over the 2 of SetLimit: %v, want ErrSkipped", err)
	}
	f.noErr("set limit", lim.SetLimit(f.ctx, "acct:7", backend.MaxRuns(3)))
	_, err = f.tryCreate(with(1))
	f.noErr("a start of code that lets 1 in, under the 3 of SetLimit", err)
	saved("after a start under SetLimit", backend.MaxRuns(3))
	f.noErr("set limit", lim.SetLimit(f.ctx, "free", backend.MaxRuns(0)))
	none := with(1)
	none.Limits[0].Key = "free"
	if _, err := f.tryCreate(none); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("a start under SetLimit 0, with no other run: %v, want ErrSkipped", err)
	}
}

// limitsStartRaises: a start brings a higher maximum than the saved one. The runs that
// wait for the key have a slot then too, at once.
func limitsStartRaises(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	_, waiters := f.waitersBehind(key, "job", "job")
	nr := newRun("new", "")
	nr.Limits = []journal.LimitKey{{Key: key.Key, Max: 4, SkipWhenFull: true}}
	f.create(nr)
	got := ids(f.claim("n1", 10, "job"))
	if len(got) != len(waiters) {
		t.Fatalf("a start raised the maximum from 1 to 4, and a claim took %v of the waiters %v", got, waiters)
	}
}

// limitsStartMaxOf: an answer of MaxOf counts for a start as it was last given. But only an
// admission asks for the next answer, so a start of a key that no run uses makes its run
// whatever the last answer was: or a key that was once closed would stay closed for good.
func limitsStartMaxOf(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "plan:7", Max: 5, SkipWhenFull: true}
	answer := func(n int) map[string]backend.Limit {
		return map[string]backend.Limit{key.Key: backend.MaxRuns(n)}
	}
	start := func() (backend.Created, error) {
		nr := newRun("mo", "")
		nr.Limits = []journal.LimitKey{key}
		return f.tryCreate(nr)
	}
	first, err := start()
	f.noErr("the first start", err)
	c := f.claimOne("mo", first.ID)
	if !f.admit(c, answer(1), key) {
		t.Fatal("the first run was refused")
	}
	_, err = start()
	f.wantErr("a start beside one run, after the answer 1", err, workflow.ErrSkipped)
	if !f.admit(c, answer(0), key) { // it has its slot
		t.Fatal("a run that has its slot was refused")
	}
	_, err = start()
	f.wantErr("a start beside one run, after the answer 0", err, workflow.ErrSkipped)
	f.done(c)

	second, err := start()
	f.noErr("a start after the answer 0, with no other run", err)
	_, err = start()
	f.wantErr("a start beside the run that will ask", err, workflow.ErrSkipped)
	if c = f.claimOne("mo", second.ID); !f.admit(c, answer(5), key) {
		t.Fatal("a run was refused after the answer 5")
	}
	_, err = start()
	f.noErr("a start after the answer 5", err)
}

// limitsOffered: a claim takes only as many of the waiting runs of a key as it
// has free slots, and no more while those are on their way to their admission:
// each further one would only be refused. When a run does not take its slot, or
// its worker dies, the next one gets it.
func limitsOffered(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 2}
	var holders []backend.Claimed
	for range 2 {
		c := f.claimOne("holder", f.createRun("holder"))
		if !f.admit(c, nil, key) {
			t.Fatal("a run was refused beside a free slot")
		}
		holders = append(holders, c)
	}
	late := f.claimOne("late", f.createRun("late")) // its admission comes when a slot is offered to a waiter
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
	f.wait(f.lease + time.Second) // both workers are dead now
	offered("the workers died", waiters[2], waiters[3])
	f.settle(on[waiters[3]], journal.Settlement{Status: journal.RunCancelled})
	offered("a dead worker's run left its slot", waiters[4])
}

// limitsLifted: when the cap is lifted (NoLimit), every run that waits for the
// key starts, however many there are, and none has to wait for another to end.
func limitsLifted(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	flows := make([]string, 300)
	for i := range flows {
		flows[i] = "job"
	}
	f.waitersBehind(key, flows...)
	f.noErr("lift the limit", lim.SetLimit(f.ctx, key.Key, backend.NoLimit))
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

// limitsRaised: the run that takes the one free slot brings a higher maximum
// with it (an answer of MaxOf). The next waiting runs have a slot then too, at
// once.
func limitsRaised(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder := f.claimOne("holder", f.createRun("holder"))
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

// limitsTwoFreed: a parent and its child each hold a slot of the key while they
// wait. One cancel ends both in one write and frees two slots, so two waiting
// runs start.
func limitsTwoFreed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 2}
	parent := f.claimOne("parent", f.createRun("parent"))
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
		if f.admit(f.claimOne("job", f.createRun("job")), nil, key) {
			t.Fatal("a run was admitted beside two that keep their slots while they wait")
		}
	}
	f.cancel("the parent", parent.Row.ID, true, nil)
	f.wantStatus(child.Row.ID, journal.RunCancelled)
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

// limitsMovedOffer: a worker claims a waiting run for the free slot, and
// before its admission the run is moved to another version. The slot goes to the next waiting
// run: no worker of the old version can take the moved run any more.
func limitsMovedOffer(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	m := f.mover()
	holder, waiters := f.waitersBehind(journal.LimitKey{Key: "acct:7", Max: 1}, "job", "job")
	f.done(holder)
	f.claimOne("job", waiters[0])
	f.noErr("move", m.Move(f.ctx, waiters[0], 2))
	f.claimOne("job", waiters[1])
}

// limitsHeldWaiter: an operator's command holds the first waiting run when the
// slot comes free, so the next one gets the slot. When the operator dies, the
// run is due at the end of the operator's lease.
func limitsHeldWaiter(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder, waiters := f.waitersBehind(key, "job")
	urgent := newRun("job", "")
	urgent.Priority, urgent.Limits = 5, []journal.LimitKey{key}
	first := f.create(urgent)[0]
	if f.admit(f.claimOne("job", first), nil, key) {
		t.Fatal("a run was admitted past a full limit")
	}
	f.operatorLease(first)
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

// limitsDeadOperator: an operator's command takes a queued run and dies. After
// its lease the run beside it is refused for the full key. Both must run when
// the slot is free, though no write told anyone that the first run is back.
func limitsDeadOperator(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	first := newRun("job", "")
	first.Limits = []journal.LimitKey{key}
	beside := f.create(first)[0]
	f.wait(time.Millisecond)
	second := newRun("job", "")
	second.Limits = []journal.LimitKey{key}
	opened := f.create(second)[0]
	f.operatorLease(opened)
	f.wait(time.Hour)
	holder := f.claimOne("holder", f.createRun("holder"))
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

// limitsKiller: a run kills each worker that claims it before the worker admits
// it. That counts as no try, so the run never fails; the slot must go to the
// next waiting run.
func limitsKiller(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder, waiters := f.waitersBehind(key, "job", "job")
	f.done(holder)
	f.claimOne("job", waiters[0])
	f.wait(f.lease + time.Second)
	f.claimOne("job", waiters[0]) // the second worker it ends
	next := f.claimOne("job", waiters[1])
	if !f.admit(next, nil, key) {
		t.Fatal("the next waiter was refused beside a free slot")
	}
}

// limitsOtherFlow: several flows share a key, and its free slot is offered to
// the first waiting run of each. When one of them has taken it, no claim takes
// the others for it. A worker that serves one flow alone is offered the slot
// though a run of another flow waits longer.
func limitsOtherFlow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	flows := []string{"job-a", "job-b", "job-c", "job-d"}
	holder, waiters := f.waitersBehind(key, flows...)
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
	cs = f.claim("n1", 1, flows...)
	if len(cs) != 1 || cs[0].Row.ID != waiters[1] {
		t.Fatalf("a claim took %d runs, want the next waiter", len(cs))
	}
	if !f.admit(cs[0], nil, key) {
		t.Fatal("the next waiter was refused beside a free slot")
	}
	f.done(cs[0])
	if cs := f.claim("n1", 1, "job-d"); len(cs) != 1 || cs[0].Row.ID != waiters[3] {
		t.Fatalf("a claim of the last flow alone took %d runs, want its waiter: the slot is free", len(cs))
	}
}

// limitsAsker: a run is claimed because its RecheckAt has passed, not because a
// slot is free. A slot that comes free before it is admitted belongs to the
// first waiting run.
func limitsAsker(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder := f.claimOne("holder", f.createRun("holder"))
	if !f.admit(holder, nil, key) {
		t.Fatal("the first run was refused")
	}
	first := f.claimOne("job", f.createRun("job"))
	f.wait(time.Millisecond)
	second := f.claimOne("job", f.createRun("job"))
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
