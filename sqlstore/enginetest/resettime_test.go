package enginetest_test

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestResetCarriesItsCommitTime: a reset's stored times (the run's due
// time) come from the store's clock in the reset's own transaction, not
// from the engine's reading in ResetRequest.Now (6.5; M3 final review,
// minor 6: the engine's earlier reading was written as given).
func TestResetCarriesItsCommitTime(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		id := r.done("", false)
		r.clk.Advance(time.Hour)
		lease, err := r.be.AcquireForOperator(r.ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		stale := r.clk.Now().Add(-50 * time.Minute) // the engine read its time long before the write
		if _, err := r.be.Reset(r.ctx, id, lease, journal.ResetRequest{From: journal.FromBody, Now: stale}); err != nil {
			t.Fatal(err)
		}
		row, err := r.be.Get(r.ctx, workflow.RunRef{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		if !row.DueAt.Equal(r.clk.Now()) {
			t.Fatalf("the reset run is due at %v, want the reset's commit time %v (the engine's reading was %v)", row.DueAt, r.clk.Now(), stale)
		}
	})
}
