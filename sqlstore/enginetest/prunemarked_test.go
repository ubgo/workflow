package enginetest_test

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestOnePruneTakesAllRunsOfAnOldMassUndo: somebody undid 451 orders in one go, more than one
// read of a prune looks at. Each is as old as its undo. One prune after that
// takes them all, and one before it none.
func TestOnePruneTakesAllRunsOfAnOldMassUndo(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		const more = 450
		clk := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
		r := newRig(t, limited(t, 2*time.Minute), e, clk)
		id := r.create("order")
		r.finish(r.claim(1, "order")[0])
		clk.Advance(48 * time.Hour)
		if _, err := r.s.Begin(r.ctx, journal.BeginRequest{Run: id, Operator: true, Undone: &journal.UndoMark{Whole: true}}); err != nil {
			t.Fatal(err)
		}
		cloneRun(t, r.s, e.Table(r.loc, "runs"), string(id), more)
		undone := clk.Now()
		for _, c := range []struct {
			what   string
			before time.Time
			want   int
		}{{"up to the undos", undone, 0}, {"up to an hour later", undone.Add(time.Hour), more + 1}} {
			if n, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: c.before, N: 1000}); err != nil || n != c.want {
				t.Errorf("a prune %s took %d runs, %v; want %d", c.what, n, err, c.want)
			}
			if there, err := r.be.Query(r.ctx, backend.RunQuery{Statuses: []workflow.RunStatus{journal.RunDone}, Limit: 1}); err != nil || (len(there.Runs) == 0) != (c.want > 0) {
				t.Errorf("after the prune %s: %d runs, %v", c.what, len(there.Runs), err)
			}
		}
	})
}
