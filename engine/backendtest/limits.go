package backendtest

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var limitCases = []testCase{
	{"limits/at-most-n-under-concurrent-claims", limitsConcurrent},
	{"limits/admit-takes-all-or-none", limitsAllOrNone},
	{"limits/admit-under-a-stale-lease", limitsFenced},
	{"limits/admit-with-fewer-keys-gives-back", limitsFewerKeys},
	{"limits/a-run-that-names-a-key-is-never-claimed-as-free", limitsNoLimits},
	{"limits/reserved-keys-come-from-create", limitsReserved},
	{"limits/moved-run-waits-for-no-old-key", limitsMoved},
	{"limits/continue-keeps-slots", limitsContinue},
	{"limits/backoff-frees-the-slot", limitsBackoffFrees},
	{"limits/default-holds-through-backoff", limitsDefaultHolds},
	{"limits/a-cancelled-run-holds-nothing", limitsCancelled},
	{"limits/maxof-typed-answers", limitsMaxOf},
	{"limits/holding-counts-queued-and-running", limitsHolding},
	{"limits/a-cap-says-where-it-came-from", limitsCapSource},
	{"limits/set-limit-frees-the-waiters", limitsSet},
	{"limits/who-waits-and-who-holds", limitsWho},
}

// limitsConcurrent: workers claim, admit and finish runs of one key with a
// cap of 2 at once; never more than 2 hold a slot, and every run finishes.
func limitsConcurrent(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	const runs, workers, capN = 30, 6, 2
	key := journal.LimitKey{Key: "tenant:1", Max: capN}
	for range runs {
		f.createRun("lim")
	}
	const limit = 20 * time.Second
	var holding, peak, done, looks atomic.Int64
	var given, looked broadcast // a run may be there to claim, or none will come any more; and a worker looked for one
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				var cs []backend.Claimed
				if !given.within(f.ctx, limit, func() bool {
					cs, _, _ = f.be.Claim(f.ctx, f.request(fmt.Sprintf("w%d", i), 1, "lim"))
					looks.Add(1)
					looked.tell()
					return len(cs) > 0 || done.Load() >= runs
				}) || len(cs) == 0 {
					return
				}
				c := cs[0]
				ok, _, err := lim.Admit(f.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: []journal.LimitKey{key}})
				if err != nil {
					t.Error(err)
					return
				}
				if !ok { // given back, as the engine does, no try counted
					_, _ = f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Abandon: true})
					given.tell()
					continue
				}
				n := holding.Add(1)
				looked.tell()
				for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
				}
				// long enough for one too many to come, however busy the machine: the
				// workers with no run looked for one, again and again
				from := looks.Load()
				looked.within(f.ctx, limit, func() bool {
					if holding.Load() > capN || looks.Load() >= from+workers {
						return true
					}
					given.tell()
					return false
				})
				holding.Add(-1) // before the settle gives the slot back
				if _, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
					t.Error(err)
					return
				}
				done.Add(1)
				given.tell()
			}
		}()
	}
	wg.Wait()
	if p := peak.Load(); p > capN {
		t.Fatalf("%d runs held a slot of a key capped at %d", p, capN)
	}
	if done.Load() != runs {
		t.Fatalf("%d of %d runs finished", done.Load(), runs)
	}
}

// limitsAllOrNone: a run refused for one of its keys holds a slot of none of
// them.
func limitsAllOrNone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	a, b := journal.LimitKey{Key: "a", Max: 1}, journal.LimitKey{Key: "b", Max: 1}
	if !f.admit(f.claimOne("k1", f.createRun("k1")), nil, b) {
		t.Fatal("the first run of b was refused")
	}
	if f.admit(f.claimOne("k2", f.createRun("k2")), nil, a, b) {
		t.Fatal("a run was admitted though b is full")
	}
	if !f.admit(f.claimOne("k3", f.createRun("k3")), nil, a) {
		t.Fatal("the run refused for b kept a slot of a")
	}
}

// limitsFenced: an Admit under a lease that is not the current pass's takes no
// slot and gives nothing back.
func limitsFenced(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "a", Max: 1}
	id := f.createRun("lf")
	c := f.claimOne("lf", id)
	f.settle(c, journal.Settlement{Abandon: true})
	try := func(l journal.Lease) {
		t.Helper()
		ok, _, err := lim.Admit(f.ctx, backend.Admission{Run: id, Lease: l, Keys: []journal.LimitKey{key}})
		if ok {
			t.Fatal("a run was admitted under a stale lease")
		}
		f.wantLeaseLost("Admit", err)
	}
	try(c.Lease)
	try(journal.Lease{})
	now := f.claimOne("lf", id)
	try(c.Lease)
	if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != 0 {
		t.Fatalf("refused admissions left %d holders (%v), want none", n, err)
	}
	if !f.admit(now, nil, key) {
		t.Fatal("the current pass was refused")
	}
	f.done(now)
}

// limitsNoLimits: a claim says that a run names no limit key (NoLimits) only
// when that is so: not of a run created with one, with the library's own
// alone, or whose admission named one, slot won or not.
func limitsNoLimits(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "nl:1", Max: 1}
	with := func(k journal.LimitKey) workflow.RunID {
		nr := newRun("nl", "")
		nr.Limits = []journal.LimitKey{k}
		return f.create(nr)[0]
	}
	names := map[workflow.RunID]string{with(key): "created with a key", with(journal.LimitKey{Key: "~nl", Max: 9}): "created with the library's own key"}
	winner, loser := f.createRun("nl"), f.createRun("nl")
	check := func(cs []backend.Claimed) {
		t.Helper()
		for _, c := range cs {
			if why := names[c.Row.ID]; why != "" && c.NoLimits {
				t.Errorf("a run %s was claimed as one without limits", why)
			}
		}
	}
	cs := f.claim("n1", 10, "nl")
	check(cs)
	names[winner], names[loser] = "admitted under a key", "refused under a key"
	other := journal.LimitKey{Key: "nl:2", Max: 1}
	for _, id := range []workflow.RunID{winner, loser} { // the winner first
		for _, c := range cs {
			switch {
			case c.Row.ID != id:
			case f.admit(c, nil, other) != (id == winner):
				t.Fatalf("run %s: the wrong one of two won the key of 1", names[id])
			case id == winner: // parks with its slot and comes back due
				f.settle(c, journal.Settlement{Status: journal.RunWaiting, DueAt: f.clk.Now()})
			}
		}
	}
	back := f.claimOne("nl", winner)
	check([]backend.Claimed{back})
	f.settle(back, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	check([]backend.Claimed{f.claimOne("nl", loser)})
}

// limitsFewerKeys: an Admit that names fewer keys than the run holds gives
// back the others in the same write, so a run whose body no longer limits
// it (moved to a version without LimitBy) frees the slot a waiter needs.
func limitsFewerKeys(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "fk:1", Max: 1}
	holder := f.createRun("fk")
	hc := f.claimOne("fk", holder)
	if !f.admit(hc, nil, key) {
		t.Fatal("the first run was not admitted under an empty key")
	}
	// the holder parks and comes back due, its slot held
	f.settle(hc, journal.Settlement{Status: journal.RunWaiting, DueAt: f.clk.Now()})
	waiter := f.createRun("fk")
	cs := f.claim("n1", 10, "fk")
	var hc2 backend.Claimed
	for _, c := range cs {
		switch c.Row.ID {
		case holder:
			hc2 = c
		case waiter:
			if f.admit(c, nil, key) {
				t.Fatal("a second run was admitted while the first holds the key of 1")
			}
			if _, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: waiter, Abandon: true}); err != nil && !errors.Is(err, journal.ErrLeaseLost) {
				t.Fatalf("give back: %v", err)
			}
		}
	}
	if hc2.Row.ID != holder {
		t.Fatalf("claim took %v, want the holder back", ids(cs))
	}
	if !f.admit(hc2, nil) {
		t.Fatal("the holder was refused with no keys")
	}
	wc := f.claimOne("fk", waiter)
	if !f.admit(wc, nil, key) {
		t.Fatal("the waiter was refused after the holder named no key: the dropped slot was kept")
	}
	f.settle(wc, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
	f.settle(hc2, journal.Settlement{Status: journal.RunDone, Output: []byte(`1`)})
}

// limitsReserved: the keys the library reserved (they start with "~") are in
// no Admission: the backend keeps them from NewRun.Limits and judges them at
// every admission of the run, beside the keys its body names.
func limitsReserved(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	tick := func(flow string) backend.Claimed {
		nr := newRun(flow, "")
		nr.Limits = []journal.LimitKey{{Key: "~sched/nightly", Max: 1}}
		return f.claimOne(flow, f.create(nr)[0])
	}
	first := tick("rt1")
	if !f.admit(first, nil, journal.LimitKey{Key: "own", Max: 5}) {
		t.Fatal("the first run of the reserved key was refused")
	}
	if f.admit(tick("rt2"), nil) {
		t.Fatal("a second run was admitted under a reserved key of 1 it was created with")
	}
	f.done(first)
	second := f.claim("n1", 10, "rt2")
	if len(second) != 1 || !f.admit(second[0], nil) {
		t.Fatal("the second run was not admitted after the first gave the reserved slot back")
	}
}

// limitsMoved: a run refused for a full key is not passed over for it once it
// is moved to a version whose body may name another key, or none.
func limitsMoved(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	f.need(backend.CapMove)
	f.noErr("set limit", lim.SetLimit(f.ctx, "a", backend.MaxRuns(0)))
	id := f.createRun("lm")
	if f.admit(f.claimOne("lm", id), nil, journal.LimitKey{Key: "a", Max: 1}) {
		t.Fatal("a run was admitted under MaxRuns(0)")
	}
	f.noErr("move", f.be.(backend.Mover).Move(f.ctx, id, 2))
	cs := f.claimAs("n1", "lm", 10, backend.ServedVersion{Version: 2})
	if len(cs) != 1 || cs[0].Row.ID != id {
		t.Fatalf("claim took %v, want the run moved to version 2, whose body names no limit", ids(cs))
	}
	if !f.admit(cs[0], nil) {
		t.Fatal("the moved run was refused with no key")
	}
}

// limitsContinue: a run that continues as new keeps its limit slots into
// the next generation: another run of the key is refused meanwhile, and the
// next generation is admitted.
func limitsContinue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "feed:1", Max: 1}
	nr := newRun("ct", "")
	nr.Limits = []journal.LimitKey{key}
	a := f.create(nr)[0]
	ca := f.claimOne("ct", a)
	if !f.admit(ca, nil, key) {
		t.Fatal("the first run of an empty key was refused")
	}
	f.settle(ca, journal.Settlement{Status: journal.RunQueued, Continue: &journal.Continue{Input: []byte(`{}`), Codec: journal.JSONCodec,
		Instance: journal.NewInstanceID(), Target: 1}})
	if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != 1 {
		t.Fatalf("after the continue: Holding %d, %v; want 1", n, err)
	}
	nb := newRun("ct", "")
	nb.Limits = []journal.LimitKey{key}
	b := f.create(nb)[0]
	cs := f.claim("n1", 10, "ct")
	byID := map[workflow.RunID]backend.Claimed{}
	for _, c := range cs {
		byID[c.Row.ID] = c
	}
	cb, okB := byID[b]
	ca2, okA := byID[a]
	if !okA || !okB {
		t.Fatalf("claim took %v, want both runs", ids(cs))
	}
	if f.admit(cb, nil, key) { // first, so a slot given back at the continue is free for it
		t.Fatal("another run of the key was admitted while the continued run held its slot")
	}
	if !f.admit(ca2, nil, key) {
		t.Fatal("the next generation was refused its own slot")
	}
}

// parkedHolder claims a run of key cap 1, admits it and settles it queued
// for a retry backoff an hour out; then it tries a second run of the key.
func parkedHolder(t *testing.T, h Harness, release bool) (second bool) {
	f := newFixture(t, h)
	key := journal.LimitKey{Key: "account:7", Max: 1, ReleaseWhileWaiting: release}
	a := f.createRun("bo")
	ca := f.claimOne("bo", a)
	if !f.admit(ca, nil, key) {
		t.Fatal("the first run of an empty key was refused")
	}
	f.settle(ca, journal.Settlement{Status: journal.RunQueued, DueAt: f.clk.Now().Add(time.Hour)})
	b := f.createRun("bo")
	cb := f.claimOne("bo", b)
	return f.admit(cb, nil, key)
}

// limitsBackoffFrees: warehouse's case: a run under ReleaseWhileWaiting
// that backs off gives its slot to another run of the key.
func limitsBackoffFrees(t *testing.T, h Harness) {
	if !parkedHolder(t, h, true) {
		t.Fatal("a run backing off under ReleaseWhileWaiting kept its slot")
	}
}

// limitsDefaultHolds: by default the run keeps its slot through the backoff.
func limitsDefaultHolds(t *testing.T, h Harness) {
	if parkedHolder(t, h, false) {
		t.Fatal("a run backing off gave its slot back without ReleaseWhileWaiting")
	}
}

// limitsCancelled: a run that holds a slot between two tries is cancelled, and
// one whose worker died is cancelled by the next claim: both let it go.
func limitsCancelled(t *testing.T, h Harness) {
	for _, dead := range []bool{false, true} {
		t.Run(map[bool]string{false: "between tries", true: "its worker died"}[dead], func(t *testing.T) {
			f := newFixture(t, h)
			key := journal.LimitKey{Key: "account:9", Max: 1}
			a := f.createRun("gone")
			ca := f.claimOne("gone", a)
			if !f.admit(ca, nil, key) {
				t.Fatal("the first run of an empty key was refused")
			}
			if !dead {
				f.settle(ca, journal.Settlement{Status: journal.RunQueued, DueAt: f.clk.Now().Add(time.Hour)})
			}
			if _, err := f.be.Cancel(f.ctx, a); err != nil {
				t.Fatal(err)
			}
			b := f.createRun("gone")
			if dead {
				f.wait(f.lease + f.lease/4)
			}
			if cb := f.claimOne("gone", b); !f.admit(cb, nil, key) {
				t.Fatal("a cancelled run still holds the only slot")
			}
		})
	}
}

// limitsMaxOf: Admission.Max is written before room is checked: NoLimit
// admits every run, MaxRuns(0) none, and an invalid answer or none on a key's
// first admission takes the LimitKey's maximum.
func limitsMaxOf(t *testing.T, h Harness) {
	cases := []struct {
		name  string
		answr map[string]backend.Limit
		want  int
	}{
		{"no-limit", map[string]backend.Limit{"plan:a": backend.NoLimit}, 4},
		{"max-0", map[string]backend.Limit{"plan:a": backend.MaxRuns(0)}, 0},
		{"no-answer", nil, 2},
		{"invalid-answer", map[string]backend.Limit{"plan:a": backend.MaxRuns(-1)}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, h)
			key := journal.LimitKey{Key: "plan:a", Max: 2}
			admitted := 0
			for range 4 {
				c := f.claimOne("mx", f.createRun("mx"))
				if f.admit(c, tc.answr, key) {
					admitted++
					continue
				}
				// a refused Admit gave the run back in its own write: the
				// lease is over, and the claim passes the run over
				if _, err := f.be.Settle(f.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunFailed, Now: f.clk.Now()}); !errors.Is(err, journal.ErrLeaseLost) {
					t.Fatalf("settle after a refused Admit: %v, want ErrLeaseLost", err)
				}
			}
			if admitted != tc.want {
				t.Fatalf("%d of 4 runs admitted, want %d", admitted, tc.want)
			}
		})
	}
}

// limitsHolding: Holding counts the queued and running runs that name a
// key; a failed one holds nothing.
func limitsHolding(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "repo:7", Max: 1} // not SkipWhenFull: Create would skip the second start
	for range 2 {
		nr := newRun("hd", "")
		nr.Limits = []journal.LimitKey{key}
		f.create(nr)
	}
	if n, _, err := lim.Holding(f.ctx, key.Key); err != nil || n != 2 {
		t.Fatalf("two queued runs: Holding %d, %v; want 2", n, err)
	}
	cs := f.claim("n1", 1, "hd")
	if len(cs) != 1 || !f.admit(cs[0], nil, key) {
		t.Fatal("the first run was not admitted")
	}
	f.settle(cs[0], journal.Settlement{Status: journal.RunFailed})
	n, max, err := lim.Holding(f.ctx, key.Key)
	if err != nil || n != 1 {
		t.Fatalf("one queued and one failed run: Holding %d, %v; want 1", n, err)
	}
	if c, capped := max.N(); !max.Valid() || !capped || c != 1 {
		t.Fatalf("the stored cap after the first admission is %v, want MaxRuns(1)", max)
	}
	if n, l, _ := lim.Holding(f.ctx, "never:used"); n != 0 || l.Valid() {
		t.Fatalf("a key never admitted: %d holders, cap valid %v; want 0 and no cap", n, l.Valid())
	}
}

// limitsCapSource: a LimitBy maximum is the code's, so a later admission's
// replaces an earlier one's, up or down: a release that changes LimitBy(1) to
// LimitBy(5) means it. A cap that SetLimit or a MaxOf answer stored is the
// operator's or the app's, and no LimitBy maximum changes it.
func limitsCapSource(t *testing.T, h Harness) {
	type step struct {
		set    *backend.Limit // SetLimit first
		max    int            // the LimitBy maximum of this admission
		answer *backend.Limit // and its MaxOf answer
		want   bool
	}
	one, two := backend.MaxRuns(1), backend.MaxRuns(2)
	for _, tc := range []struct {
		name  string
		steps []step
	}{
		{"LimitBy raised", []step{{max: 1, want: true}, {max: 1}, {max: 3, want: true}, {max: 3, want: true}, {max: 3}}},
		{"LimitBy lowered", []step{{max: 3, want: true}, {max: 3, want: true}, {max: 2}, {max: 3, want: true}}},
		{"SetLimit stays", []step{{set: &one, max: 5, want: true}, {max: 5}}},
		{"SetLimit after LimitBy stays", []step{{max: 5, want: true}, {set: &one, max: 5}, {max: 9}}},
		{"a MaxOf answer stays", []step{{max: 5, answer: &one, want: true}, {max: 5}, {max: 5, answer: &two, want: true}, {max: 9}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, h)
			lim := f.limiter()
			for i, s := range tc.steps {
				if s.set != nil {
					f.noErr("set limit", lim.SetLimit(f.ctx, "k", *s.set))
				}
				var answers map[string]backend.Limit
				if s.answer != nil {
					answers = map[string]backend.Limit{"k": *s.answer}
				}
				// a flow of its own, so the claim takes this run and no waiter
				flow := "cap" + string(rune('a'+i))
				c := f.claimOne(flow, f.createRun(flow))
				if got := f.admit(c, answers, journal.LimitKey{Key: "k", Max: s.max}); got != s.want {
					t.Fatalf("admission %d, under LimitBy(%d): %v, want %v", i+1, s.max, got, s.want)
				}
			}
		})
	}
}

// limitsSet: SetLimit takes effect at once: MaxRuns(0) admits nothing, and a cap
// raised lets the claim take the runs that wait for the key.
func limitsSet(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "tenant:9", Max: 5}
	f.noErr("set limit", lim.SetLimit(f.ctx, key.Key, backend.MaxRuns(0)))
	if _, l, err := lim.Holding(f.ctx, key.Key); err != nil || !l.Valid() || l != backend.MaxRuns(0) {
		t.Fatalf("the stored cap is %+v (%v), want MaxRuns(0)", l, err)
	}
	id := f.createRun("ls")
	if f.admit(f.claimOne("ls", id), nil, key) {
		t.Fatal("a run was admitted under MaxRuns(0)")
	}
	if cs := f.claim("n1", 10, "ls"); len(cs) != 0 {
		t.Fatal("claim took a run that waits for a key at MaxRuns(0)")
	}
	for _, l := range []backend.Limit{backend.MaxRuns(1), backend.NoLimit} {
		f.noErr("set limit", lim.SetLimit(f.ctx, key.Key, l))
		if !f.admit(f.claimOne("ls", id), nil, key) {
			t.Fatalf("a run was refused after its key's cap was set to %+v", l)
		}
		id = f.createRun("ls")
		if l == backend.MaxRuns(1) && f.admit(f.claimOne("ls", id), nil, key) {
			t.Fatal("a second run was admitted under MaxRuns(1)")
		}
	}
}

// limitsWho: a run that waits for a full limit says which, the holders of a key
// can be listed and counted, and each key somebody waits for is found with the
// first of its waiters, however many there are.
func limitsWho(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	a, b := journal.LimitKey{Key: "a", Max: 2}, journal.LimitKey{Key: "b", Max: 1}
	h1, h2, h3 := f.holdAndPark("h1", a), f.holdAndPark("h2", a), f.holdAndPark("h3", b)
	waiter := func(flow string, k journal.LimitKey) workflow.RunID {
		id := f.createRun(flow)
		if f.admit(f.claimOne(flow, id), nil, k) {
			t.Fatal("a run was admitted past a full limit")
		}
		f.wait(time.Millisecond)
		return id
	}
	first, _, other := waiter("w1", a), waiter("w2", a), waiter("w3", b)
	if r := f.get(first); r.FullKey != "a" || r.Status != journal.RunQueued {
		t.Errorf("the waiting run is %s and names %q, want queued and a", r.Status, r.FullKey)
	}
	if r := f.get(h1); r.FullKey != "" {
		t.Errorf("a holder waits for %q", r.FullKey)
	}
	two := []workflow.RunID{h1, h2}
	slices.Sort(two)
	for _, n := range []int{1, 5} {
		rows, total, err := lim.Holders(f.ctx, "a", n)
		if f.noErr("holders", err); total != 2 || !slices.Equal(rowIDs(rows), two[:min(n, 2)]) {
			t.Errorf("up to %d holders of a: %v of %d, want %v of 2", n, rowIDs(rows), total, two[:min(n, 2)])
		}
	}
	got := map[string]workflow.RunID{}
	for after := ""; ; { // a page of one key each
		rows, err := lim.Waiters(f.ctx, after, 1)
		f.noErr("waiters", err)
		if len(rows) == 0 {
			break
		}
		if after = rows[0].FullKey; len(rows) > 1 || got[after] != "" {
			t.Fatalf("a page of one key has %v after %v", rowIDs(rows), got)
		}
		got[after] = rows[0].ID
	}
	if len(got) != 2 || got["a"] != first || got["b"] != other {
		t.Errorf("the first waiters are %v, want a: %s, b: %s", got, first, other)
	}
	c := f.claimOne("h3", h3)
	if !f.admit(c, nil, b) {
		t.Fatal("a holder was refused its own slot")
	}
	f.done(c)
	if rows, total, err := lim.Holders(f.ctx, "b", 5); err != nil || total != 0 || len(rows) != 0 {
		t.Errorf("holders of b after its run ended: %v of %d, %v", rowIDs(rows), total, err)
	}
	c = f.claimOne("w3", other)
	if r := f.get(other); r.FullKey != "" {
		t.Errorf("a claimed run still names %q", r.FullKey)
	}
	if !f.admit(c, nil, b) {
		t.Fatal("the waiter was refused beside a free slot")
	}
}

func rowIDs(rows []backend.RunRow) []workflow.RunID {
	var out []workflow.RunID
	for _, r := range rows {
		out = append(out, r.ID)
	}
	return out
}
