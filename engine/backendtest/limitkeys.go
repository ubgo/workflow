package backendtest

import (
	"testing"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/admit-takes-all-or-none", limitsAllOrNone)
	register("limits/admit-under-a-stale-lease", limitsFenced)
	register("limits/reserved-keys-come-from-create", limitsReserved)
	register("limits/moved-run-waits-for-no-old-key", limitsMoved)
}

// limitsAllOrNone: a run refused for one of its keys holds a slot of none of
// them.
func limitsAllOrNone(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.limiter()
	a, b := journal.LimitKey{Key: "a", Max: 1}, journal.LimitKey{Key: "b", Max: 1}
	if !f.admit(f.claimOne("k1", f.one("k1")), nil, b) {
		t.Fatal("the first run of b was refused")
	}
	if f.admit(f.claimOne("k2", f.one("k2")), nil, a, b) {
		t.Fatal("a run was admitted though b is full")
	}
	if !f.admit(f.claimOne("k3", f.one("k3")), nil, a) {
		t.Fatal("the run refused for b kept a slot of a")
	}
}

// limitsFenced: an Admit under a lease that is not the current pass's takes no
// slot and gives nothing back.
func limitsFenced(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "a", Max: 1}
	id := f.one("lf")
	c := f.claimOne("lf", id)
	f.settle(c, journal.Settlement{Abandon: true})
	try := func(l journal.Lease) {
		t.Helper()
		ok, _, err := lim.Admit(f.ctx, backend.Admission{Run: id, Lease: l, Keys: []journal.LimitKey{key}})
		if ok {
			t.Fatal("a run was admitted under a stale lease")
		}
		f.lost("Admit", err)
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
	f.no("set limit", lim.SetLimit(f.ctx, "a", backend.MaxRuns(0)))
	id := f.one("lm")
	if f.admit(f.claimOne("lm", id), nil, journal.LimitKey{Key: "a", Max: 1}) {
		t.Fatal("a run was admitted under MaxRuns(0)")
	}
	f.no("move", f.be.(backend.Mover).Move(f.ctx, id, 2))
	cs := f.claimAs("n1", "lm", 10, backend.ServedVersion{Version: 2})
	if len(cs) != 1 || cs[0].Row.ID != id {
		t.Fatalf("claim took %v, want the run moved to version 2, whose body names no limit", ids(cs))
	}
	if !f.admit(cs[0], nil) {
		t.Fatal("the moved run was refused with no key")
	}
}
