package enginetest_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAStartNamesTheDamagedRow: a start under a kept key finds the pruned run of the key,
// whose saved state cannot be read, and a start without a version finds such a row of its
// flow. Both errors are a DamagedError with the name of the row.
func TestAStartNamesTheDamagedRow(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)))
		nr := planRun()
		nr.Key, nr.KeepKey = "invoice-9", true
		r.add(nr)
		r.finish(r.claim(1, "plan")[0])
		r.clk.Advance(time.Hour)
		if n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), N: 10}); err != nil || n != 1 {
			t.Fatalf("setting: pruned %d runs, %v; want 1", n, err)
		}
		again := planRun()
		again.Key, again.KeepKey = nr.Key, true
		if cs, err := r.be.Create(r.ctx, again); err != nil || !cs[0].Pruned {
			t.Fatalf("setting: a start under the kept key: %+v, %v; want the pruned run", cs, err)
		}
		r.spoil(nr.ID)
		_, err := r.be.Create(r.ctx, again)
		damagedIs(t, "a start under the key of a damaged run", err, nr.ID)

		byRef := planRun()
		byRef.Version = 0
		if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+e.Table(r.loc, "flows")+" SET current_v = 1, defaults = '[' WHERE name = 'plan'"); err != nil {
			t.Fatal(err)
		}
		_, err = r.be.Create(r.ctx, byRef)
		var damaged *backend.DamagedError
		if !errors.As(err, &damaged) || !slices.Equal(damaged.Names, []string{"plan"}) {
			t.Errorf("a start of a damaged flow answers %v, want a DamagedError that names the flow", err)
		}
	})
}

// TestATextInANumberOfAFlowStopsNoOther (SQLite, which allows it): a worker that serves
// the damaged flow and another claims the runs of the other.
func TestATextInANumberOfAFlowStopsNoOther(t *testing.T) {
	e := enginetest.SQLite()
	r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)))
	r.claim(0, "bad", "plan") // makes both rows
	for _, col := range []string{"current_v", "ramp", "ramp_pct", "rev", "live_within"} {
		id := r.create("plan")
		set := func(to any) {
			if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+e.Table(r.loc, "flows")+" SET "+col+" = ? WHERE name = 'bad'", to); err != nil {
				t.Fatal(err)
			}
		}
		set("high")
		cs, _, err := r.be.Claim(r.ctx, claimBy("n-"+col, time.Minute, 5, "bad", "plan"))
		if err != nil || len(cs) != 1 || cs[0].Row.ID != id {
			t.Fatalf("%s: claimed %d runs, %v; want the one of the other flow", col, len(cs), err)
		}
		r.finish(cs[0])
		set(0)
	}
}
