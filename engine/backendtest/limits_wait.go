package backendtest

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/outside-holders-wait-for-recheck", limitsOutside)
	register("limits/admit-with-fewer-keys-gives-back", limitsFewerKeys)
	register("create/skip-when-full-is-one-write", createSkipWhenFull)
	register("versions/fleet-version-every-node-runs", versionsFleet)
}

func init() {
	register("limits/refused-admit-waits-for-a-slot", limitsRefusedWaits)
}

func init() {
	register("limits/runs-that-wait-for-each-other-all-end", limitsCircle)
	register("limits/a-refused-run-keeps-a-default-limit", limitsKept)
	register("limits/a-full-key-hides-no-other-key", limitsBacklog)
	register("limits/a-snoozing-backlog-takes-turns", limitsSnoozers)
	register("limits/a-refusal-leaves-other-waits-alone", limitsAsideOnly)
	register("limits/random-keys-all-end", limitsRandom)
}

func init() {
	register("limits/a-woken-run-meets-one-that-wants-its-key", limitsWoken)
	register("limits/two-running-flows-swap-keys", limitsSwap)
	register("limits/who-waits-and-who-holds", limitsWho)
	register("limits/a-parent-that-gives-way-blocks-no-child", limitsParent)
	register("limits/a-refusal-leaves-a-moved-run-alone", limitsMovedAside)
	register("limits/a-refusal-leaves-a-continued-run-alone", limitsContinuedAside)
	register("limits/runs-asked-again-let-others-pass", limitsAskedAgain)
}

func init() {
	register("limits/run-stopped-by-its-child-wins-its-slot-again", limitsStopped)
	register("limits/resumed-run-wins-its-slot-again", limitsResumed)
	register("limits/parked-holder-keeps-its-slot", limitsParked)
	register("limits/refused-on-another-key-hides-no-waiter", limitsTwoKeys)
}

func init() {
	register("limits/refused-admit-rechecks-at", limitsRecheckAt)
}

// refuse admits the claimed run under key with the cap max and the
// RecheckAt given, expects a refusal, and gives the run back as the engine
// does.
func (f *fixture) refuse(c backend.Claimed, key journal.LimitKey, max backend.Limit, at time.Time) {
	f.t.Helper()
	ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: []journal.LimitKey{key},
		Max: map[string]backend.Limit{key.Key: max}, RecheckAt: at})
	if err != nil || ok {
		f.t.Fatalf("admit under %+v: %v, %v; want refused", max, ok, err)
	}
	if _, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Abandon: true}); err != nil && !errors.Is(err, journal.ErrLeaseLost) {
		f.t.Fatalf("give back: %v", err)
	}
}

// limitsRefusedWaits: a run whose Admit is refused because its key is full
// is queued again with no try counted, and Claim skips it until the holder
// gives its slot back; then it is claimed and admitted.
func limitsRefusedWaits(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "acct:7", Max: 1}
	holder := f.one("ra")
	hc := f.claimOne("ra", holder)
	if !f.admit(hc, nil, key) {
		t.Fatal("the first run was not admitted under an empty key")
	}
	waiter := f.one("ra")
	wc := f.claimOne("ra", waiter)
	if f.admit(wc, nil, key) {
		t.Fatal("a second run was admitted under a full key of 1")
	}
	// The engine gives a refused run back; a backend whose Admit already
	// queued it has ended the lease, which is the same end.
	_, err := f.be.Settle(f.ctx, wc.Lease, journal.Settlement{Run: waiter, Abandon: true})
	if err != nil && !errors.Is(err, journal.ErrLeaseLost) {
		t.Fatalf("give back after a refused admit: %v", err)
	}
	r := f.get(waiter)
	if r.Status != journal.RunQueued || r.Attempt != wc.Row.Attempt || r.BodyTries != wc.Row.BodyTries {
		t.Fatalf("refused run: %s, attempt %d, tries %d; want queued, no try counted", r.Status, r.Attempt, r.BodyTries)
	}
	for range 3 {
		if cs := f.claim("n2", 10, "ra"); len(cs) != 0 {
			t.Fatalf("claim took the run waiting for a full key")
		}
	}
	f.settle(hc, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	again := f.claimOne("ra", waiter)
	if !f.admit(again, map[string]backend.Limit{}, key) {
		t.Fatal("the waiting run was refused after the slot was given back")
	}
	f.settle(again, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
}

// limitsOutside: holders counted outside the backend (Admission.Outside, the
// HeldOutside answer) fill a key as its own holders do: the run is refused,
// and the claim passes it over until its RecheckAt, though the backend's
// own count of the key is zero; then it is claimed and admitted once the
// outside holders are gone (design 6.8).
func limitsOutside(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapLimits)
	key := journal.LimitKey{Key: "v2:acct", Max: 1}
	id := f.one("lo")
	c := f.claimOne("lo", id)
	now, err := f.be.Now(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	ok, _, err := f.limiter().Admit(f.ctx, backend.Admission{Run: id, Lease: c.Lease, Keys: []journal.LimitKey{key},
		Outside: map[string]int{key.Key: 1}, RecheckAt: now.Add(10 * time.Second)})
	if err != nil || ok {
		t.Fatalf("admit under a key one outside holder fills: %v, %v; want refused", ok, err)
	}
	if _, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: id, Abandon: true}); err != nil && !errors.Is(err, journal.ErrLeaseLost) {
		t.Fatalf("give back: %v", err)
	}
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
	f.settle(again, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
}

// limitsRecheckAt: a run refused with no RecheckAt waits for a slot or a
// new stored cap; one refused with a RecheckAt is claimed again once that
// time passes, though no slot was given back and the cap did not change, so
// a cap an app raised outside the engine admits it (design 6.8).
func limitsRecheckAt(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapLimits)
	key := journal.LimitKey{Key: "plan:9", Max: 5}
	still := f.one("rk-still")
	f.refuse(f.claimOne("rk-still", still), key, backend.MaxRuns(0), time.Time{})
	now, err := f.be.Now(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	soon := f.one("rk-soon")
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
	f.settle(c, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
}

// limitsStopped: a run that stopped as changed because of its child gave its
// slot back like any stopped run, whoever stopped it. When an act on the child
// makes it due again it waits for a slot beside the run that took its place:
// the cap holds, for the parent and for the runs above it.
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
				claim("top", f.one("top"))
				mid := f.callTo(pass["top"], "pay#0", "mid", "m", nil).ID
				f.park(pass["top"], "pay#0", "m")
				claim("mid", mid)
				child := f.callTo(pass["mid"], "pay#0", "child", "k", nil).ID
				f.park(pass["mid"], "pay#0", "k")
				f.childChanged("child", child)

				other := f.claimOne("other", f.one("other"))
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
		c := f.claimOne("lr", f.one("lr"))
		if !f.admit(c, nil, key) {
			t.Fatal("the first run of the key was refused")
		}
		f.no("put", f.be.Put(f.ctx, c.Row.ID, c.Lease, rec("a#0", journal.StatusDone)))
		f.settle(c, journal.Settlement{Status: s})
		if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != 0 {
			t.Fatalf("a %s run holds %d slots (%v), want none", s, n, err)
		}
		other := f.claimOne("lr", f.one("lr"))
		if !f.admit(other, nil, key) {
			t.Fatalf("a %s run still holds its slot", s)
		}
		f.no("resume", only(f.be.Resume(f.ctx, c.Row.ID)))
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
		_, err := f.createOne(skip)
		if release {
			f.no("a start beside a waiting run that released its slot", err)
			continue
		}
		f.is("a start beside a waiting holder", err, workflow.ErrSkipped)
	}
}

// limitsTwoKeys: a waiter that is let through on the freed key and refused on
// its second one waits for that one now: the others waiting on the first key
// get their turn beside its free slot, and it gets its own when the second is
// given back.
func limitsTwoKeys(t *testing.T, h Harness) {
	f := newFixture(t, h)
	a, b := journal.LimitKey{Key: "acct:1", Max: 1}, journal.LimitKey{Key: "bank:1", Max: 1}
	holds := func(flow string, k journal.LimitKey) backend.Claimed {
		c := f.claimOne(flow, f.one(flow))
		if !f.admit(c, nil, k) {
			t.Fatalf("the first run of %s was refused", k.Key)
		}
		return c
	}
	inA, inB := holds("tka", a), holds("tkb", b)
	both := f.one("tkboth")
	if f.admit(f.claimOne("tkboth", both), nil, a, b) {
		t.Fatal("a full key admitted a run")
	}
	f.wait(10 * time.Millisecond)
	only := f.one("tkonly")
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

// limitsCircle: each run holds a key and then asks for the next one's too, two
// and three in a circle, also through one of two holders of a key, and when a
// lowered cap closes it. The run whose key is held by a refused one gives back
// all it holds, so all of them end (design 6.8).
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
					f.no("SetLimit", lim.SetLimit(f.ctx, key(i).Key, backend.MaxRuns(2)))
				}
			}
			names := make([]string, c.n)
			for i := range c.n {
				names[i] = "circle" + string(rune('0'+i))
				if c.max == 2 { // another holder, which sleeps on
					o := "sleeper" + string(rune('0'+i))
					s := f.claimOne(o, f.one(o))
					if !f.admit(s, nil, key(i)) {
						t.Fatal("the sleeper was refused")
					}
					f.settle(s, journal.Settlement{Status: journal.RunWaiting})
				}
				f.holds(names[i], key(i))
			}
			if c.lower {
				for i := range c.n {
					f.no("SetLimit", lim.SetLimit(f.ctx, key(i).Key, backend.MaxRuns(1)))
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

// limitsKept: a run whose sleep gave back one limit finds it full, held by a
// run that works. It keeps its default limit, "held to the end of the run", so
// no other run of that key starts in the middle of it.
func limitsKept(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	talk := journal.LimitKey{Key: "conversation", Max: 1}
	account := journal.LimitKey{Key: "account", Max: 1, ReleaseWhileWaiting: true}
	id := f.holds("stream", talk, account)
	other := f.claimOne("other", f.one("other"))
	if !f.admit(other, nil, account) {
		t.Fatal("a sleeping run kept a slot it gives back while it waits")
	}
	if f.admit(f.claimOne("stream", id), nil, talk, account) {
		t.Fatal("a run was admitted past a full limit")
	}
	if f.admit(f.claimOne("second", f.one("second")), nil, talk) {
		t.Fatal("another run of the conversation started in the middle of the first")
	}
	f.done(other)
	c := f.claimOne("stream", id)
	if !f.admit(c, nil, talk, account) {
		t.Fatal("the run was refused though both its limits are free or its own")
	}
	f.done(c)
}

// limitsBacklog: many runs of one full key are due before one run of a free
// key. The first refusal makes the whole backlog wait, so the other run comes
// next, not after a claim and a refusal of each (design 6.8). The backlog then
// runs one after the other, and a time to ask again counts for all of it.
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
				f.no("admit", err)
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
		for c, left := first, backlog; ; {
			f.done(c)
			if left--; left == 0 {
				break
			}
			c, _ = next()
		}
	}
}

// limitsSnoozers: more runs than the key has slots, and each does a little and
// snoozes, giving its slot back. A run that wakes comes after the ones that
// waited longer, so each gets its turn before any gets a second one; at its old
// place the first few would share the slot for ever.
func limitsSnoozers(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "account", Max: 2, ReleaseWhileWaiting: true}
	const runs, turns = 7, 4
	had := map[workflow.RunID]int{}
	for range runs {
		had[f.one("poller")] = 0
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

// limitsAsideOnly: what a refusal says of the other runs of its key counts for
// two kinds of run not. One that holds a slot would then wait and never give it
// back, though the run it waits for waits for that slot. One that waits for
// another key may have been woken by it, and the wake would be lost.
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
		other := f.holds("holder", m)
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
}

// limitsWoken: a sleeping run holds one key and gave back the other; the run
// that took it asks for the first and waits. The sleeper wakes and asks for its
// second key: that is where the circle would close (design 6.8).
func limitsWoken(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	kept, lent := journal.LimitKey{Key: "kept", Max: 1}, journal.LimitKey{Key: "lent", Max: 1}
	lent.ReleaseWhileWaiting = true
	sleeper := f.holds("sleeper", kept, lent)
	lent.ReleaseWhileWaiting = false
	taker := f.holds("taker", lent)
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

// limitsMovedAside: what a refusal says of the other runs of its key does not
// count for a run moved since it was made. Its keys are those of its old version,
// and the new one may name none: an operator moves it to get it past the limit.
// Not when a run of the old version is refused, and not when one of the new is.
func limitsMovedAside(t *testing.T, h Harness) {
	for _, pin := range []int{1, 2} {
		f := newFixture(t, h)
		lim := f.limiter()
		f.need(backend.CapMove)
		key := journal.LimitKey{Key: "account", Max: 1}
		f.no("set limit", lim.SetLimit(f.ctx, key.Key, backend.MaxRuns(0)))
		start := func(pin int) workflow.RunID {
			r := newRun("post", "")
			r.Version, r.Limits = pin, []journal.LimitKey{key}
			f.wait(time.Millisecond)
			return f.create(r)[0]
		}
		refused, moved := start(pin), start(1)
		f.no("move", f.be.(backend.Mover).Move(f.ctx, moved, 2))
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

// limitsContinuedAside: nor for a run that went on with another input
// (ContinueAsNew) since it named its keys: that input may name others.
func limitsContinuedAside(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "account", Max: 1, ReleaseWhileWaiting: true}
	refused := f.claimOne("post", f.one("post"))
	on := f.claimOne("post", f.one("post"))
	if !f.admit(on, nil, key) {
		t.Fatal("the first run of the key was refused")
	}
	f.settle(on, next("i_second"))
	f.no("set limit", lim.SetLimit(f.ctx, key.Key, backend.MaxRuns(0)))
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
// back behind the runs that are due since before that. At their old place they
// would take every turn when refusing them lasts as long as the delay.
func limitsAskedAgain(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	of := map[workflow.RunID]string{}
	for _, k := range []string{"a", "b", "c"} {
		of[f.one("job")] = k
		f.wait(time.Millisecond)
	}
	free := f.one("job")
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
		if f.no("admit", err); ok {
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
			plans[f.one("mix")] = p
		}
		var open []backend.Claimed
		for ended, idle := 0, 0; ended < runs; {
			if rnd.IntN(2) == 0 && len(open) < 4 {
				cs := f.claim("n1", 1, "mix")
				if len(cs) == 0 && len(open) == 0 {
					if idle++; idle == 5 {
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
			switch p.stage++; {
			case p.stage == stages:
				f.done(c)
				ended++
			case rnd.IntN(2) == 0:
				f.settle(c, next("g"+string(rune('0'+p.stage))+string(c.Row.ID)))
			default:
				f.settle(c, journal.Settlement{Status: journal.RunWaiting, DueAt: f.now()})
			}
		}
	}
}
