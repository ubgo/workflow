package backendtest

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/outside-holders-wait-for-recheck", limitsOutside)
	register("limits/admit-with-fewer-keys-gives-back", limitsFewerKeys)
	register("limits/a-run-that-names-a-key-is-never-claimed-as-free", limitsNoLimits)
	register("create/skip-when-full-is-one-write", createSkipWhenFull)
	register("versions/fleet-version-every-node-runs", versionsFleet)
}

// limitsOutside: holders counted outside the backend (Admission.Outside, the
// HeldOutside answer) fill a key as its own holders do: the run is refused,
// and the claim passes it over until its RecheckAt, though the backend's
// own count of the key is zero; then it is claimed and admitted once the
// outside holders are gone (design 6.8).
func limitsOutside(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapLimits)
	if f.real {
		t.Skip("needs a fake clock")
	}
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
	winner, loser := f.one("nl"), f.one("nl")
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
	holder := f.one("fk")
	hc := f.claimOne("fk", holder)
	if !f.admit(hc, nil, key) {
		t.Fatal("the first run was not admitted under an empty key")
	}
	// the holder parks and comes back due, its slot held
	f.settle(hc, journal.Settlement{Status: journal.RunWaiting, DueAt: f.clk.Now()})
	waiter := f.one("fk")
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

// createSkipWhenFull: starts that race for the one slot of a SkipWhenFull
// key make one run, the rest ErrSkipped: Create judges the key in its own
// write, not after a separate read (design 6.2, 6.8).
func createSkipWhenFull(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	key := journal.LimitKey{Key: "sk:1", Max: 1, SkipWhenFull: true}
	const starts = 64
	var made, skipped int
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range starts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nr := newRun("sk", "")
			nr.Limits = []journal.LimitKey{key}
			<-start
			_, err := f.be.Create(f.ctx, nr)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				made++
			case errors.Is(err, workflow.ErrSkipped):
				skipped++
			default:
				t.Errorf("create: %v, want nil or ErrSkipped", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if made != 1 || skipped != starts-1 {
		t.Fatalf("%d concurrent starts under a SkipWhenFull key of 1: %d runs, %d skipped; want 1 and %d", starts, made, skipped, starts-1)
	}
}

// versionsFleet: in fleet mode the current version is the highest version
// every live node can run (a body of it, or one that upgrades from it), not
// the lowest of each node's top version: nodes serving {1, 3} and {1, 2}
// make 1 current, since the first runs no version 2 (design 4.9 point 7).
func versionsFleet(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapFlowVersions)
	fv, ok := f.be.(backend.FlowVersioner)
	if !ok {
		t.Fatal("CapFlowVersions without FlowVersioner")
	}
	serve := func(node string, vs ...int) {
		f.claimWith("fv", func(r *backend.ClaimRequest) {
			r.Node = node
			var sv []backend.ServedVersion
			for _, v := range vs {
				sv = append(sv, backend.ServedVersion{Version: v})
			}
			r.Flows["fv"] = backend.ServedFlow{Versions: sv}
		})
	}
	current := func() int {
		r, err := fv.FlowVersion(f.ctx, backend.FlowVersionOp{Flow: "fv"})
		if err != nil {
			t.Fatalf("read flow versions: %v", err)
		}
		return r.Current
	}
	serve("n1", 1, 3)
	if c := current(); c != 3 {
		t.Fatalf("one node serving 1 and 3: current %d, want 3", c)
	}
	serve("n2", 1, 2)
	if c := current(); c != 1 {
		t.Fatalf("nodes serving {1, 3} and {1, 2}: current %d, want 1, the highest both run", c)
	}
	serve("n2", 1, 2, 3)
	if c := current(); c != 3 {
		t.Fatalf("nodes serving {1, 3} and {1, 2, 3}: current %d, want 3", c)
	}
}

func init() {
	register("limits/refused-admit-waits-for-a-slot", limitsRefusedWaits)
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
