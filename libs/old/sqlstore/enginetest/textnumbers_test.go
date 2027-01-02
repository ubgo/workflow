package enginetest_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestATextInANumberColumnStopsNoOther (SQLite, which allows it): a number column of one
// row holds a text. The other due schedule fires, both lists have the other row, and
// their errors name the bad one.
func TestATextInANumberColumnStopsNoOther(t *testing.T) {
	e := enginetest.SQLite()
	r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)))
	for _, name := range []string{"bad", "good"} {
		row := backend.ScheduleRow{Hash: "h-" + name, Next: r.clk.Now().Add(-time.Minute),
			Def: workflow.ScheduleDef{Flow: "f", Name: name, Spec: cron.Spec{Expr: "0 * * * *"}, Input: []byte(`{}`), Revision: 1}}
		if err := r.be.PutSchedule(r.ctx, row, false); err != nil {
			t.Fatal(err)
		}
	}
	bad, good := r.create("plan"), r.create("plan")
	damage := func(table, col, where string) (mend func()) {
		t.Helper()
		var was int64
		name := e.Table(r.loc, table)
		if err := r.s.DB().QueryRowContext(r.ctx, "SELECT "+col+" FROM "+name+" WHERE "+where).Scan(&was); err != nil {
			t.Fatal(err)
		}
		set := func(to any) {
			if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+name+" SET "+col+" = ? WHERE "+where, to); err != nil {
				t.Fatal(err)
			}
		}
		set("high")
		return func() { set(was) }
	}
	named := func(what string, err error, want string) {
		t.Helper()
		var damaged *backend.DamagedError
		if !errors.As(err, &damaged) || !slices.Equal(damaged.Names, []string{want}) {
			t.Errorf("%s: the error is %v, want one that names %s", what, err, want)
		}
	}
	for _, col := range []string{"revision", "last_tick", "writes"} {
		mend := damage("schedules", col, "name = 'bad'")
		due, err := r.be.FireDue(r.ctx, 10)
		if got := schedNames(due); err != nil || !slices.Equal(got, []string{"good"}) {
			t.Errorf("%s: due are %v, %v; want the good one", col, got, err)
		}
		all, err := r.be.ListSchedules(r.ctx)
		if got := schedNames(all); !slices.Equal(got, []string{"good"}) {
			t.Errorf("%s: the list has %v, want the good one", col, got)
		}
		named(col, err, "f/bad")
		mend()
	}
	for _, col := range []string{"keep_key", "library", "rank", "lease_until", "tick"} {
		mend := damage("runs", col, "id = '"+string(bad)+"'")
		page, err := r.be.Query(r.ctx, backend.RunQuery{})
		if len(page.Runs) != 1 || page.Runs[0].ID != good {
			t.Errorf("%s: the list has %d runs, want the good one", col, len(page.Runs))
		}
		named(col, err, string(bad))
		mend()
	}
}
