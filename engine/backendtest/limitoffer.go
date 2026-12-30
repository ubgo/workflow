package backendtest

import (
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("limits/a-free-slot-is-offered-once", limitsOffered)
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
	var holders []engine.Claimed
	for range 2 {
		c := f.claimOne("holder", f.one("holder"))
		if !f.admit(c, nil, key) {
			t.Fatal("a run was refused beside a free slot")
		}
		holders = append(holders, c)
	}
	var waiters []workflow.RunID
	on := map[workflow.RunID]engine.Claimed{} // the latest claim of each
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
	f.done(on[waiters[1]])
	offered("two slots are free", waiters[2], waiters[3])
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
