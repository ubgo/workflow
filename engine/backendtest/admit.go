package backendtest

import (
	"errors"
	"testing"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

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
