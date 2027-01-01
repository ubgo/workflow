package enginetest_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAScheduleWithATextInANumberIsMended (SQLite, which allows it): backend.DamagedError
// says that a schedule that cannot be read starts nothing until somebody declares it again
// with a higher Revision or puts it as an operator. Both must work when the damage is in a
// number column too, as they do when it is in def.
func TestAScheduleWithATextInANumberIsMended(t *testing.T) {
	e := enginetest.SQLite()
	for _, col := range []string{"revision", "next_at", "paused", "last_tick", "writes"} {
		for _, byOperator := range []bool{false, true} {
			r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)))
			row := backend.ScheduleRow{Hash: "h1", Next: r.clk.Now().Add(-time.Minute),
				Def: workflow.ScheduleDef{Flow: "f", Name: "s", Spec: cron.Spec{Expr: "0 * * * *"}, Input: []byte(`{}`), Revision: 1}}
			if err := r.be.PutSchedule(r.ctx, row, false); err != nil {
				t.Fatal(err)
			}
			if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+e.Table(r.loc, "schedules")+" SET "+col+" = 'high' WHERE name = 's'"); err != nil {
				t.Fatal(err)
			}
			// the setting: the row cannot be read now
			var damaged *backend.DamagedError
			if _, err := r.be.ListSchedules(r.ctx); !errors.As(err, &damaged) {
				t.Fatalf("%s: the list answers %v, want a DamagedError: the test damaged nothing", col, err)
			}
			row.Def.Revision, row.Hash = 2, "h2"
			if err := r.be.PutSchedule(r.ctx, row, byOperator); err != nil {
				t.Errorf("%s, by an operator %v: put again: %v", col, byOperator, err)
				continue
			}
			if due, err := r.be.FireDue(r.ctx, 10); err != nil || len(due) != 1 {
				t.Errorf("%s, by an operator %v: after the repair %d are due, %v; want 1", col, byOperator, len(due), err)
			}
			if !byOperator {
				continue
			}
			// a worker with the code of before starts again: what the operator put stays
			row.Def.Revision, row.Hash, row.Def.Spec.Expr = 1, "h1", "5 * * * *"
			if err := r.be.PutSchedule(r.ctx, row, false); err != nil {
				t.Errorf("%s: declared as before: %v", col, err)
			}
			if got, err := r.be.ListSchedules(r.ctx); err != nil || len(got) != 1 || got[0].Def.Spec.Expr != "0 * * * *" || got[0].Def.Revision != 1 {
				t.Errorf("%s: after that the schedule is %+v, %v; want that of the operator", col, got, err)
			}
		}
	}
}
