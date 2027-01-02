package enginetest_test

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestABusyWorkerWritesItsLostNodeRowAgain: another worker forgets the row of one that was
// silent for longer than WithNodeRows. That one is back, and full: it does not claim, it
// renews its run and gives its heartbeat. Its row comes back within one LiveWithin.
func TestABusyWorkerWritesItsLostNodeRowAgain(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		fk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		r := newRig(t, limited(t, 2*time.Minute), e, fk, sqlstore.WithNodeRows(time.Hour))
		other := e.Open(t, r.loc, sqlstore.WithClock(fk), sqlstore.WithNodeRows(time.Hour)).Backend()
		r.create("plan")
		cs, _, err := r.be.Claim(r.ctx, claimBy("n1", 3*time.Hour, 1, "plan"))
		if err != nil || len(cs) != 1 {
			t.Fatalf("setting: claimed %d runs, %v; want 1", len(cs), err)
		}
		row := func() int {
			return r.count("SELECT COUNT(*) FROM " + e.Table(r.loc, "flow_nodes") + " WHERE node = 'n1'")
		}
		if row() != 1 {
			t.Fatal("setting: the claim wrote no row of its node")
		}
		fk.Advance(2 * time.Hour) // n1 is stopped (a suspended machine), or the clock of the database jumped
		if _, _, err := other.Claim(r.ctx, claimBy("n2", time.Minute, 0, "plan")); err != nil {
			t.Fatal(err)
		}
		if row() != 0 {
			t.Fatal("setting: the new worker did not forget the row of the silent one")
		}
		beat := backend.NodeInfo{Node: "n1", Bodies: map[string][]backend.ServedVersion{"plan": {{Version: 1}}}}
		for range 4 { // one LiveWithin, a quarter at a time
			fk.Advance(15 * time.Second)
			if _, err := r.be.Renew(r.ctx, cs[0].Row.ID, cs[0].Lease, 3*time.Hour); err != nil {
				t.Fatal(err)
			}
			if err := r.be.Heartbeat(r.ctx, beat); err != nil {
				t.Fatal(err)
			}
		}
		if row() != 1 {
			t.Error("a worker that renews its run and gives its heartbeat has no node row: it counts as dead while it is full")
		}
	})
}
