package backendtest

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var limitWaitCases = []testCase{
	{"limits/refused-admit-waits-for-a-slot", limitsRefusedWaits},
	{"limits/outside-holders-wait-for-recheck", limitsOutside},
	{"limits/refused-admit-rechecks-at", limitsRecheckAt},
	{"limits/run-stopped-by-its-child-wins-its-slot-again", limitsStopped},
	{"limits/resumed-run-wins-its-slot-again", limitsResumed},
	{"limits/parked-holder-keeps-its-slot", limitsParked},
	{"limits/refused-on-another-key-hides-no-waiter", limitsTwoKeys},
	{"limits/runs-that-wait-for-each-other-all-end", limitsCircle},
	{"limits/a-refused-run-keeps-a-default-limit", limitsKept},
	{"limits/a-full-key-hides-no-other-key", limitsBacklog},
	{"limits/a-snoozing-backlog-takes-turns", limitsSnoozers},
	{"limits/a-refusal-leaves-other-waits-alone", limitsAsideOnly},
	{"limits/a-woken-run-meets-one-that-wants-its-key", limitsWoken},
	{"limits/a-refusal-leaves-a-moved-run-alone", limitsMovedAside},
	{"limits/a-refusal-leaves-a-continued-run-alone", limitsContinuedAside},
	{"limits/runs-asked-again-let-others-pass", limitsAskedAgain},
	{"limits/a-refusal-puts-off-no-timeout", limitsTimeouts},
	{"limits/random-keys-all-end", limitsRandom},
}

// refuse admits the claimed run under key with the cap max and the RecheckAt at,
// expects a refusal, and gives the run back.
func (f *fixture) refuse(c backend.Claimed, key journal.LimitKey, max backend.Limit, at time.Time) {
	f.t.Helper()
	ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: []journal.LimitKey{key},
		Max: map[string]backend.Limit{key.Key: max}, RecheckAt: at})
	if err != nil || ok {
		f.t.Fatalf("admit under %+v: %v, %v; want refused", max, ok, err)
	}
	f.giveBack(c)
}

// limitsRefusedWaits: a run whose Admit is refused because its key is full
// is queued again with no try counted, and Claim skips it until the holder
// gives its slot back; then it is claimed and admitted.
func limitsRefusedWaits(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder := f.createRun("ra")
	hc := f.claimOne("ra", holder)
	if !f.admit(hc, nil, key) {
		t.Fatal("the first run was not admitted under an empty key")
	}
	waiter := f.createRun("ra")
	wc := f.claimOne("ra", waiter)
	if f.admit(wc, nil, key) {
		t.Fatal("a second run was admitted under a full key of 1")
	}
	f.giveBack(wc)
	r := f.get(waiter)
	if r.Status != journal.RunQueued || r.Attempt != wc.Row.Attempt || r.BodyTries != wc.Row.BodyTries {
		t.Fatalf("refused run: %s, attempt %d, tries %d; want queued, no try counted", r.Status, r.Attempt, r.BodyTries)
	}
	for range 3 {
		if cs := f.claim("n2", 10, "ra"); len(cs) != 0 {
			t.Fatalf("claim took the run waiting for a full key")
		}
	}
	f.done(hc)
	again := f.claimOne("ra", waiter)
	if !f.admit(again, map[string]backend.Limit{}, key) {
		t.Fatal("the waiting run was refused after the slot was given back")
	}
	f.done(again)
}

// limitsOutside: holders the backend does not know of (Admission.Outside) fill a
// key as its own do. The run is refused, and the claim passes it over until its
// RecheckAt, though the backend itself counts no holder. After that time it is
// claimed, and admitted when the outside holders are gone.
func limitsOutside(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapLimits)
	key := journal.LimitKey{Key: "v2:acct", Max: 1}
	id := f.createRun("lo")
	c := f.claimOne("lo", id)
	now := f.now()
	ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: id, Lease: c.Lease, Keys: []journal.LimitKey{key},
		Outside: map[string]int{key.Key: 1}, RecheckAt: now.Add(10 * time.Second)})
	if err != nil || ok {
		t.Fatalf("admit under a key one outside holder fills: %v, %v; want refused", ok, err)
	}
	f.giveBack(c)
	for range 3 {
		if cs := f.claim("n1", 10, "lo"); len(cs) != 0 {
			t.Fatal("claim took a run refused for an outside holder before its RecheckAt")
		}
	}
	f.wait(11 * time.Second)
	again := f.claimOne("lo", id)
	ok, _, err = f.limiter().Admit(f.ctx, backend.Admission{Run: id, Lease: again.Lease, Keys: []journal.LimitKey{key}, Outside: map[string]int{key.Key: 0}})
	if err != nil || !ok {
		t.Fatalf("admit once the outside holder is gone: %v, %v; want admitted", ok, err)
	}
	f.done(again)
}

// limitsRecheckAt: a run refused without a RecheckAt waits until a slot is free
// or a new cap is stored. One refused with a RecheckAt is also claimed after
// that time, though no slot came free and the stored cap is the same: the app
// may have raised the cap in its own data.
func limitsRecheckAt(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapLimits)
	key := journal.LimitKey{Key: "plan:9", Max: 5}
	still := f.createRun("rk-still")
	f.refuse(f.claimOne("rk-still", still), key, backend.MaxRuns(0), time.Time{})
	now := f.now()
	soon := f.createRun("rk-soon")
	f.refuse(f.claimOne("rk-soon", soon), key, backend.MaxRuns(0), now.Add(10*time.Second))
	if cs := f.claim("n1", 10, "rk-still", "rk-soon"); len(cs) != 0 {
		t.Fatalf("claim took %d runs refused under MaxRuns(0) before RecheckAt", len(cs))
	}
	f.wait(11 * time.Second)
	if cs := f.claim("n1", 10, "rk-still"); len(cs) != 0 {
		t.Fatal("a run refused with no RecheckAt was claimed with no slot given back and the cap unchanged")
	}
	c := f.claimOne("rk-soon", soon)
	if !f.admit(c, map[string]backend.Limit{key.Key: backend.MaxRuns(1)}, key) {
		t.Fatal("the run was refused after its cap was raised to 1")
	}
	f.done(c)
}

// limitsStopped: a run that stopped because its child changed gives its slot
// back, like any run that stops. When an operator acts on the child, the run is
// due again and waits for a slot behind the run that took its place. The cap
// also holds for the runs above it.
func limitsStopped(t *testing.T, h Harness) {
	for name, act := range childActs {
		for _, holder := range []string{"mid", "top"} {
			t.Run(name+"/"+holder, func(t *testing.T) {
				f := newFixture(t, h)
				f.limiter()
				key := journal.LimitKey{Key: "conv:1", Max: 1}
				pass := map[string]backend.Claimed{}
				claim := func(flow string, id workflow.RunID) {
					c := f.claimOne(flow, id)
					pass[flow] = c
					if flow == holder && !f.admit(c, nil, key) {
						t.Fatal("the first run of the key was refused")
					}
				}
				claim("top", f.createRun("top"))
				mid := f.callTo(pass["top"], "pay#0", "mid", "m", nil).ID
				f.park(pass["top"], "pay#0", "m")
				claim("mid", mid)
				child := f.callTo(pass["mid"], "pay#0", "child", "k", nil).ID
				f.park(pass["mid"], "pay#0", "k")
				f.childChanged("child", child)

				other := f.claimOne("other", f.createRun("other"))
				if !f.admit(other, nil, key) {
					t.Fatalf("a run of the key was refused while its holder stands changed")
				}
				act(f, child)
				again := f.claimOne(holder, pass[holder].Row.ID)
				if f.admit(again, nil, key) {
					t.Fatalf("after the child's %s two runs hold a key of 1", name)
				}
				if cs := f.claim("n1", 10, holder); len(cs) != 0 {
					t.Fatal("claim took the run that waits for the slot")
				}
				f.done(other)
				if !f.admit(f.claimOne(holder, again.Row.ID), nil, key) {
					t.Fatal("the run was refused after the slot was given back")
				}
			})
		}
	}
}

// limitsResumed: a failed or changed run gives its slot back when it settles,
// so another run of the key goes on, and wins it again when a resume makes it
// due.
func limitsResumed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	for _, s := range []workflow.RunStatus{journal.RunFailed, journal.RunChanged} {
		key := journal.LimitKey{Key: "acct:" + string(s), Max: 1}
		c := f.claimOne("lr", f.createRun("lr"))
		if !f.admit(c, nil, key) {
			t.Fatal("the first run of the key was refused")
		}
		f.noErr("put", f.be.Put(f.ctx, c.Row.ID, c.Lease, rec("a#0", journal.StatusDone)))
		f.settle(c, journal.Settlement{Status: s})
		if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != 0 {
			t.Fatalf("a %s run holds %d slots (%v), want none", s, n, err)
		}
		other := f.claimOne("lr", f.createRun("lr"))
		if !f.admit(other, nil, key) {
			t.Fatalf("a %s run still holds its slot", s)
		}
		f.noErr("resume", errOf(f.be.Resume(f.ctx, c.Row.ID)))
		if f.admit(f.claimOne("lr", c.Row.ID), nil, key) {
			t.Fatalf("a resumed %s run was admitted beside the holder of a key of 1", s)
		}
		f.done(other)
		again := f.claimOne("lr", c.Row.ID)
		if !f.admit(again, nil, key) {
			t.Fatalf("the resumed run was refused after the slot was given back")
		}
		f.done(again)
	}
}

// limitsParked: a run that waits keeps its slot, so it counts as a holder and
// a start that skips when full makes no run; under ReleaseWhileWaiting it
// gives the slot back and does not count.
func limitsParked(t *testing.T, h Harness) {
	for _, release := range []bool{false, true} {
		f := newFixture(t, h)
		lim := f.limiter()
		key := journal.LimitKey{Key: "conv:1", Max: 1, ReleaseWhileWaiting: release}
		nr := newRun("lp", "")
		nr.Limits = []journal.LimitKey{key}
		id := f.create(nr)[0]
		c := f.claimOne("lp", id)
		if !f.admit(c, nil, key) {
			t.Fatal("the first run of the key was refused")
		}
		f.settle(c, journal.Settlement{Status: journal.RunWaiting, DueAt: f.now().Add(time.Hour)})
		want := map[bool]int{false: 1, true: 0}[release]
		if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != want {
			t.Fatalf("a waiting run with ReleaseWhileWaiting %v counts as %d holders (%v), want %d", release, n, err, want)
		}
		skip := newRun("lp", "")
		skip.Limits = []journal.LimitKey{{Key: key.Key, Max: 1, SkipWhenFull: true}}
		_, err := f.tryCreate(skip)
		if release {
			f.noErr("a start beside a waiting run that released its slot", err)
			continue
		}
		f.wantErr("a start beside a waiting holder", err, workflow.ErrSkipped)
	}
}

// limitsTwoKeys: a run waits for two keys. It gets the first when that comes
// free and is refused on the second. From then on it waits for the second, and
// the other runs that wait for the first take their turn. It is claimed again
// when the second comes free.
func limitsTwoKeys(t *testing.T, h Harness) {
	f := newFixture(t, h)
	a, b := journal.LimitKey{Key: "acct:1", Max: 1}, journal.LimitKey{Key: "bank:1", Max: 1}
	holds := func(flow string, k journal.LimitKey) backend.Claimed {
		c := f.claimOne(flow, f.createRun(flow))
		if !f.admit(c, nil, k) {
			t.Fatalf("the first run of %s was refused", k.Key)
		}
		return c
	}
	inA, inB := holds("tka", a), holds("tkb", b)
	both := f.createRun("tkboth")
	if f.admit(f.claimOne("tkboth", both), nil, a, b) {
		t.Fatal("a full key admitted a run")
	}
	f.wait(10 * time.Millisecond)
	only := f.createRun("tkonly")
	if f.admit(f.claimOne("tkonly", only), nil, a) {
		t.Fatal("a full key admitted a run")
	}
	f.done(inA)
	if f.admit(f.claimOne("tkboth", both), nil, a, b) {
		t.Fatal("the run was admitted while its second key is full")
	}
	last := f.claimOne("tkonly", only)
	if !f.admit(last, nil, a) {
		t.Fatal("the run was refused beside a free slot")
	}
	f.done(inB)
	f.done(last)
	if !f.admit(f.claimOne("tkboth", both), nil, a, b) {
		t.Fatal("the run was refused though both its keys are free")
	}
}

// limitsCircle: runs that wait for each other all end. Each holds a key and asks
// for the key of the next, two or three in a circle, also through one of two
// holders of a key, and when a lowered cap closes the circle. A refused run
// whose own key another run waits for must give back all it holds.
func limitsCircle(t *testing.T, h Harness) {
	for _, c := range []struct {
		name  string
		n     int
		max   int
		lower bool // the caps are 1 only once every run holds its key
	}{{"two", 2, 1, false}, {"three", 3, 1, false}, {"one of two holders", 2, 2, false}, {"a lowered cap", 2, 1, true}} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, h)
			lim := f.limiter()
			key := func(i int) journal.LimitKey { return journal.LimitKey{Key: string(rune('a' + i%c.n)), Max: c.max} }
			if c.lower {
				for i := range c.n {
					f.noErr("SetLimit", lim.SetLimit(f.ctx, key(i).Key, backend.MaxRuns(2)))
				}
			}
			names := make([]string, c.n)
			for i := range c.n {
				names[i] = "circle" + string(rune('0'+i))
				if c.max == 2 { // another holder, which sleeps on
					o := "sleeper" + string(rune('0'+i))
					s := f.claimOne(o, f.createRun(o))
					if !f.admit(s, nil, key(i)) {
						t.Fatal("the sleeper was refused")
					}
					f.settle(s, journal.Settlement{Status: journal.RunWaiting})
				}
				f.holdAndPark(names[i], key(i))
			}
			if c.lower {
				for i := range c.n {
					f.noErr("SetLimit", lim.SetLimit(f.ctx, key(i).Key, backend.MaxRuns(1)))
				}
			}
			ended := 0
			for round := 0; ended < c.n; round++ {
				if round == 10*c.n {
					t.Fatalf("%d of %d runs ended, the others wait for each other", ended, c.n)
				}
				i := round % c.n
				for _, run := range f.claim("n1", 1, names[i]) {
					if f.admit(run, nil, key(i), key(i+1)) {
						f.done(run)
						ended++
					}
				}
			}
		})
	}
}

// limitsKept: a run gave back one of its two limits while it slept, and finds it
// full when it wakes, held by a run that works. It keeps the slot of the other
// limit, which is held to the end of the run, so no other run of that key starts
// in between.
func limitsKept(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	talk := journal.LimitKey{Key: "conversation", Max: 1}
	account := journal.LimitKey{Key: "account", Max: 1, ReleaseWhileWaiting: true}
	id := f.holdAndPark("stream", talk, account)
	other := f.claimOne("other", f.createRun("other"))
	if !f.admit(other, nil, account) {
		t.Fatal("a sleeping run kept a slot it gives back while it waits")
	}
	if f.admit(f.claimOne("stream", id), nil, talk, account) {
		t.Fatal("a run was admitted past a full limit")
	}
	if f.admit(f.claimOne("second", f.createRun("second")), nil, talk) {
		t.Fatal("another run of the conversation started in the middle of the first")
	}
	f.done(other)
	c := f.claimOne("stream", id)
	if !f.admit(c, nil, talk, account) {
		t.Fatal("the run was refused though both its limits are free or its own")
	}
	f.done(c)
}

// limitsBacklog: many runs of one full key are due before one run of a free key.
// The first refusal lets all of them wait, so the run of the free key comes
// next, and not after a claim and a refusal of each. The others then run one
// after the other. A RecheckAt given with the refusal counts for all of them.
func limitsBacklog(t *testing.T, h Harness) {
	for _, recheck := range []bool{false, true} {
		f := newFixture(t, h)
		f.limiter()
		start := func(key string) workflow.RunID {
			r := newRun("post", "")
			r.Limits = []journal.LimitKey{{Key: key, Max: 1}}
			return f.create(r)[0]
		}
		of := map[workflow.RunID]string{}
		const backlog = 12
		for range backlog {
			of[start("a")] = "a"
		}
		var at time.Time
		if recheck {
			at = f.now().Add(time.Minute)
		}
		// next claims until a run is admitted and says how many were refused before it
		next := func() (backend.Claimed, int) {
			t.Helper()
			for refused := 0; refused <= backlog; refused++ {
				cs := f.claim("n1", 1, "post")
				if len(cs) == 0 {
					t.Fatalf("no run is due after %d refusals", refused)
				}
				ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: cs[0].Row.ID, Lease: cs[0].Lease, RecheckAt: at,
					Keys: []journal.LimitKey{{Key: of[cs[0].Row.ID], Max: 1}}})
				f.noErr("admit", err)
				if ok {
					return cs[0], refused
				}
			}
			t.Fatal("every run was refused")
			return backend.Claimed{}, 0
		}
		first, _ := next()
		f.wait(time.Millisecond) // due after the backlog, not at the same moment
		b := start("b")
		of[b] = "b"
		other, refused := next()
		if other.Row.ID != b || refused > 1 {
			t.Fatalf("run %s of key %s came after %d refusals, want the one of the free key after 1 at most", other.Row.ID, of[other.Row.ID], refused)
		}
		f.done(other)
		if cs := f.claim("n1", 1, "post"); len(cs) != 0 {
			t.Fatal("a run of the full key was claimed again before a slot was free")
		}
		f.done(first)
		for range backlog - 1 {
			c, _ := next()
			f.done(c)
		}
	}
	// room comes where the backend cannot see it, so only the RecheckAt helps
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "a", Max: 1}
	const waiting = 4
	for range waiting {
		r := newRun("post", "")
		r.Limits = []journal.LimitKey{key}
		f.create(r)
	}
	cs := f.claim("n1", 1, "post")
	if len(cs) != 1 {
		t.Fatalf("a claim of one run took %d", len(cs))
	}
	f.refuse(cs[0], key, backend.MaxRuns(0), f.now().Add(10*time.Second))
	if cs := f.claim("n1", waiting, "post"); len(cs) != 0 {
		t.Fatalf("a claim took %d runs of the full key before the RecheckAt", len(cs))
	}
	f.wait(11 * time.Second)
	if cs := f.claim("n1", waiting, "post"); len(cs) != waiting {
		t.Fatalf("after the RecheckAt of one refusal a claim took %d runs, want all %d that wait for the key", len(cs), waiting)
	}
}

// limitsTimeouts: two runs of a flow with a Timeout of a minute wait for a full key.
// The minute of the older one is over when a claim takes the younger one first, and
// that one is refused. A claim finds the older one still, since only a pass can end
// it, and the younger one when its own minute is over and not before: also when the
// refusals say that room may come from outside at a later time.
func limitsTimeouts(t *testing.T, h Harness) {
	for _, recheck := range []time.Duration{0, 5 * time.Minute} {
		f := newFixture(t, h)
		key := journal.LimitKey{Key: "acct:7", Max: 1}
		holder := f.createRun("holder")
		if !f.admit(f.claimOne("holder", holder), nil, key) {
			t.Fatal("the first run was refused")
		}
		refuse := func(c backend.Claimed) {
			t.Helper()
			a := backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: []journal.LimitKey{key}, Timeout: time.Minute}
			if recheck != 0 {
				a.RecheckAt = f.now().Add(recheck)
			}
			if ok, _, err := f.limiter().Admit(f.ctx, a); err != nil || ok {
				t.Fatalf("admit at a full key: %v, %v; want refused", ok, err)
			}
		}
		// take claims one run and wants it to be id.
		take := func(what string, n int, id workflow.RunID) backend.Claimed {
			t.Helper()
			cs := f.claim("n1", n, "job")
			if len(cs) != 1 || cs[0].Row.ID != id {
				t.Fatalf("recheck in %v: %s: a claim took %d runs, want that one", recheck, what, len(cs))
			}
			return cs[0]
		}
		create := func() workflow.RunID {
			r := newRun("job", "")
			r.Limits = []journal.LimitKey{key}
			return f.create(r)[0]
		}
		older := create()
		refuse(take("the older run is due", 1, older))
		f.wait(50 * time.Second)
		younger := create()
		f.wait(15 * time.Second)
		refuse(take("the younger run is due longer than the older one", 1, younger))
		f.done(take("the minute of the older run is over", 10, older))
		f.wait(40 * time.Second)
		if cs := f.claim("n1", 10, "job"); len(cs) != 0 {
			t.Fatalf("recheck in %v: a claim took %d runs, want none: the minute of the younger run is not over", recheck, len(cs))
		}
		f.wait(10 * time.Second)
		f.done(take("the minute of the younger run is over", 10, younger))
	}
}

// limitsSnoozers: more runs than the key has slots, and each works a little and
// then snoozes, which gives its slot back. A run that wakes comes after those
// that waited longer, so each gets a turn before any gets its second. If it kept
// its old place, the first few would share the slots for ever.
func limitsSnoozers(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "account", Max: 2, ReleaseWhileWaiting: true}
	const runs, turns = 7, 4
	had := map[workflow.RunID]int{}
	for range runs {
		had[f.createRun("poller")] = 0
		f.wait(time.Millisecond)
	}
	for left := runs * turns; left > 0; {
		var working []backend.Claimed
		for _, c := range f.claim("n1", 3, "poller") { // one more than the key takes
			if f.admit(c, nil, key) {
				working = append(working, c)
			}
		}
		if len(working) == 0 {
			t.Fatalf("no run works, and %d turns are left", left)
		}
		for _, c := range working {
			for id, n := range had {
				if n < had[c.Row.ID] {
					t.Fatalf("run %s starts again after %d turns, and run %s had %d", c.Row.ID, had[c.Row.ID], id, n)
				}
			}
			had[c.Row.ID]++
			left--
			f.settle(c, journal.Settlement{Status: journal.RunQueued, DueAt: f.now().Add(time.Millisecond)})
			f.wait(2 * time.Millisecond) // no two wake at the same moment
		}
	}
}

// limitsAsideOnly: a refusal lets the other runs of the key wait too, but not
// two kinds of them. A run that holds a slot must stay due: others wait for that
// slot, and it would never give it back. A run that already waits for another
// key must keep that wait: it may just have been woken for it, and would miss
// that, and a person who looks is told the key it was refused for.
func limitsAsideOnly(t *testing.T, h Harness) {
	m, o := journal.LimitKey{Key: "machine", Max: 1}, journal.LimitKey{Key: "operator", Max: 1}
	setUp := func(t *testing.T) (f *fixture, start func(keys ...journal.LimitKey) workflow.RunID, turn func() (backend.Claimed, bool)) {
		f = newFixture(t, h)
		f.limiter()
		of := map[workflow.RunID][]journal.LimitKey{}
		start = func(keys ...journal.LimitKey) workflow.RunID {
			r := newRun("job", "")
			r.Limits = keys
			of[r.ID] = keys
			return f.create(r)[0]
		}
		turn = func() (backend.Claimed, bool) {
			t.Helper()
			cs := f.claim("n1", 1, "job")
			if len(cs) == 0 {
				t.Fatal("no run is due beside a free slot, or one its holder would give back")
			}
			return cs[0], f.admit(cs[0], nil, of[cs[0].Row.ID]...)
		}
		return f, start, turn
	}
	t.Run("a holder", func(t *testing.T) {
		f, start, turn := setUp(t)
		loose := m
		loose.ReleaseWhileWaiting = true
		start(m)
		speaker := f.claim("n1", 1, "job")[0] // its admission comes last
		id := start(o, loose)                 // it sleeps with the operator's slot, and wants both when it wakes
		c, ok := turn()
		if !ok {
			t.Fatal("the first run was refused")
		}
		f.settle(c, journal.Settlement{Status: journal.RunQueued, DueAt: f.now()})
		other := f.holdAndPark("holder", m)
		if f.admit(f.claimOne("holder", other), nil, m, o) { // it waits with the machine's slot
			t.Fatal("a run was admitted past a full limit")
		}
		if f.admit(speaker, nil, m) { // refused, for every run that waits for the machine alone
			t.Fatal("a run was admitted past a full limit")
		}
		if c, ok := turn(); ok || c.Row.ID != id { // it gives way
			t.Fatalf("run %s: admitted %v, want the one that slept, refused", c.Row.ID, ok)
		}
		if !f.admit(f.claimOne("holder", other), nil, m, o) {
			t.Fatal("the run that got both slots was refused")
		}
	})
	t.Run("a woken run", func(t *testing.T) {
		f, start, turn := setUp(t)
		start(m)
		speaker := f.claim("n1", 1, "job")[0] // its admission comes last
		start(m)
		if _, ok := turn(); !ok {
			t.Fatal("the first run was refused")
		}
		start(o)
		holder, ok := turn()
		if !ok {
			t.Fatal("the first run was refused")
		}
		for range 12 { // more than one free slot wakes
			start(o, m)
			f.wait(time.Millisecond)
		}
		last := start(o)
		if _, ok := turn(); ok { // all of them wait for the operator now
			t.Fatal("a run was admitted past a full limit")
		}
		f.done(holder)
		if f.admit(speaker, nil, m) {
			t.Fatal("a run was admitted past a full limit")
		}
		for range 15 {
			if c, ok := turn(); ok {
				if c.Row.ID != last {
					t.Fatalf("run %s was admitted past a full limit", c.Row.ID)
				}
				return
			}
		}
		t.Fatal("the run of the free key alone got no turn")
	})
	t.Run("a run that waits for another key", func(t *testing.T) {
		f, start, turn := setUp(t)
		start(m)
		speaker := f.claim("n1", 1, "job")[0] // its admission comes last
		for _, k := range []journal.LimitKey{m, o} {
			start(k)
			if _, ok := turn(); !ok {
				t.Fatalf("the first run of %s was refused", k.Key)
			}
		}
		both := start(o, m)
		if _, ok := turn(); ok {
			t.Fatal("a run was admitted past a full limit")
		}
		if f.admit(speaker, nil, m) {
			t.Fatal("a run was admitted past a full limit")
		}
		if got := f.get(both).FullKey; got != o.Key {
			t.Fatalf("the run refused for %s waits for %q once another was refused for %s", o.Key, got, m.Key)
		}
	})
}

// limitsWoken: a sleeping run holds one key and gave back another. The run that
// took the other asks for the first and waits. The sleeper wakes and asks for
// its second key again. Now each has what the other wants, and still both must
// end.
func limitsWoken(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	kept, lent := journal.LimitKey{Key: "kept", Max: 1}, journal.LimitKey{Key: "lent", Max: 1}
	lent.ReleaseWhileWaiting = true
	sleeper := f.holdAndPark("sleeper", kept, lent)
	lent.ReleaseWhileWaiting = false
	taker := f.holdAndPark("taker", lent)
	if f.admit(f.claimOne("taker", taker), nil, lent, kept) {
		t.Fatal("a run was admitted under a key a sleeping run holds")
	}
	for round, ended := 0, 0; ended < 2; round++ {
		if round == 10 {
			t.Fatalf("%d of 2 runs ended, the others wait for each other: %s, %s", ended, f.get(sleeper).Status, f.get(taker).Status)
		}
		for _, flow := range []string{"sleeper", "taker"} {
			for _, c := range f.claim("n1", 1, flow) {
				if f.admit(c, nil, kept, lent) {
					f.done(c)
					ended++
				}
			}
		}
	}
}

// limitsMovedAside: a refusal does not let a run of the key wait that was moved
// to another version since it was made. Its keys are those of the old version,
// and the new one may name none: that is why an operator moves a stuck run. It
// holds whether the refused run is of the old version or of the new.
func limitsMovedAside(t *testing.T, h Harness) {
	for _, pin := range []int{1, 2} {
		f := newFixture(t, h)
		lim := f.limiter()
		f.need(backend.CapMove)
		key := journal.LimitKey{Key: "account", Max: 1}
		f.noErr("set limit", lim.SetLimit(f.ctx, key.Key, backend.MaxRuns(0)))
		start := func(pin int) workflow.RunID {
			r := newRun("post", "")
			r.Version, r.Limits = pin, []journal.LimitKey{key}
			f.wait(time.Millisecond)
			return f.create(r)[0]
		}
		refused, moved := start(pin), start(1)
		f.noErr("move", f.mover().Move(f.ctx, moved, 2))
		cs := f.claimAs("n1", "post", 1, backend.ServedVersion{Version: pin})
		if len(cs) != 1 || cs[0].Row.ID != refused {
			t.Fatalf("claim took %v, want the first run", ids(cs))
		}
		if f.admit(cs[0], nil, key) {
			t.Fatal("a run was admitted under MaxRuns(0)")
		}
		cs = f.claimAs("n1", "post", 5, backend.ServedVersion{Version: 2})
		if len(cs) != 1 || cs[0].Row.ID != moved {
			t.Fatalf("claim took %v after a run of version %d was refused, want the moved run, whose version names no limit", ids(cs), pin)
		}
		if !f.admit(cs[0], nil) {
			t.Fatal("the moved run was refused with no key")
		}
	}
}

// limitsContinuedAside: a refusal does not let a run of the key wait that
// continued as new since it named its keys: its new input may name others.
func limitsContinuedAside(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "account", Max: 1, ReleaseWhileWaiting: true}
	refused := f.claimOne("post", f.createRun("post"))
	on := f.claimOne("post", f.createRun("post"))
	if !f.admit(on, nil, key) {
		t.Fatal("the first run of the key was refused")
	}
	f.settle(on, nextGeneration("i_second"))
	f.noErr("set limit", lim.SetLimit(f.ctx, key.Key, backend.MaxRuns(0)))
	if f.admit(refused, nil, key) {
		t.Fatal("a run was admitted under MaxRuns(0)")
	}
	cs := f.claim("n1", 5, "post")
	if len(cs) != 1 || cs[0].Row.ID != on.Row.ID {
		t.Fatalf("claim took %v after a run of the key was refused, want the run that went on with another input", ids(cs))
	}
	if !f.admit(cs[0], nil) {
		t.Fatal("a run was refused with no key")
	}
}

// limitsAskedAgain: runs of full keys that are asked again after a delay come
// back behind the runs that were already due. At their old place they would take
// every turn, when refusing them all takes as long as the delay.
func limitsAskedAgain(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	of := map[workflow.RunID]string{}
	for _, k := range []string{"a", "b", "c"} {
		of[f.createRun("job")] = k
		f.wait(time.Millisecond)
	}
	free := f.createRun("job")
	for range 5 {
		cs := f.claim("n1", 1, "job")
		if len(cs) == 0 {
			t.Fatal("no run is due, and one names no limit")
		}
		c := cs[0]
		if c.Row.ID == free {
			return
		}
		f.wait(time.Second) // a slow worker
		ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, RecheckAt: f.now().Add(2 * time.Second),
			Keys: []journal.LimitKey{{Key: of[c.Row.ID], Max: 1}}, Max: map[string]backend.Limit{of[c.Row.ID]: backend.MaxRuns(0)}})
		f.noErr("admit", err)
		if ok {
			t.Fatal("a run was admitted under MaxRuns(0)")
		}
	}
	t.Fatal("after 5 refusals the run of no limit had no turn")
}

// limitsRandom: runs with one to three keys of four, which change at each of
// their stages, at a ContinueAsNew or a sleep, some given back while the run
// sleeps. Whatever the order, every run ends.
func limitsRandom(t *testing.T, h Harness) {
	seeds := uint64(30)
	if testing.Short() {
		seeds = 5
	}
	for seed := range seeds {
		f := newFixture(t, h)
		f.limiter()
		rnd := rand.New(rand.NewPCG(seed, 22))
		const runs, stages = 8, 4
		type plan struct {
			stage int
			keys  [stages][]journal.LimitKey
		}
		plans := map[workflow.RunID]*plan{}
		for range runs {
			p := &plan{}
			for s := range p.keys {
				for _, k := range rnd.Perm(4)[:1+rnd.IntN(3)] {
					p.keys[s] = append(p.keys[s], journal.LimitKey{Key: string(rune('a' + k)), Max: 1 + k/3, ReleaseWhileWaiting: rnd.IntN(3) == 0})
				}
			}
			plans[f.createRun("mix")] = p
		}
		var open []backend.Claimed
		for ended, idle := 0, 0; ended < runs; {
			if rnd.IntN(2) == 0 && len(open) < 4 {
				cs := f.claim("n1", 1, "mix")
				if len(cs) == 0 && len(open) == 0 {
					idle++
					if idle == 5 {
						t.Fatalf("seed %d: %d of %d runs ended, the others wait for each other", seed, ended, runs)
					}
				}
				for _, c := range cs {
					idle = 0
					if p := plans[c.Row.ID]; f.admit(c, nil, p.keys[p.stage]...) {
						open = append(open, c)
					}
				}
				continue
			}
			if len(open) == 0 {
				continue
			}
			i := rnd.IntN(len(open))
			c := open[i]
			open = append(open[:i], open[i+1:]...)
			p := plans[c.Row.ID]
			p.stage++
			switch {
			case p.stage == stages:
				f.done(c)
				ended++
			case rnd.IntN(2) == 0:
				f.settle(c, nextGeneration("g"+string(rune('0'+p.stage))+string(c.Row.ID)))
			default:
				f.settle(c, journal.Settlement{Status: journal.RunWaiting, DueAt: f.now()})
			}
		}
	}
}
