package backendtest

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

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

// limitsRecheckAt: a run refused with no RecheckAt waits for a slot or a
// new stored cap; one refused with a RecheckAt is claimed again once that
// time passes, though no slot was given back and the cap did not change, so
// a cap an app raised outside the engine admits it (design 6.8).
func limitsRecheckAt(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.need(backend.CapLimits)
	if f.real {
		t.Skip("needs a fake clock")
	}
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
