package backendtest

import (
	"math/rand/v2"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/runs-that-wait-for-each-other-all-end", limitsCircle)
	register("limits/a-refused-run-keeps-a-default-limit", limitsKept)
	register("limits/a-full-key-hides-no-other-key", limitsBacklog)
	register("limits/a-snoozing-backlog-takes-turns", limitsSnoozers)
	register("limits/a-refusal-leaves-other-waits-alone", limitsAsideOnly)
	register("limits/random-keys-all-end", limitsRandom)
}

// holds admits a new run of the flow under the keys and parks it, due at once.
func (f *fixture) holds(flow string, keys ...journal.LimitKey) workflow.RunID {
	f.t.Helper()
	id := f.one(flow)
	c := f.claimOne(flow, id)
	if !f.admit(c, nil, keys...) {
		f.t.Fatalf("the first run under %v was refused", keys)
	}
	f.settle(c, journal.Settlement{Status: journal.RunWaiting, DueAt: f.now()})
	return id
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
