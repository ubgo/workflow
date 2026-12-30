package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("schedules/row-keeps-every-field", schedulesRow)
	register("schedules/advance-records-the-tick", schedulesTick)
	register("schedules/firedue-up-to-n", schedulesUpTo)
	register("schedules/delete", schedulesDelete)
}

// schedule reads the one schedule of the backend.
func (f *fixture) schedule() backend.ScheduleRow {
	f.t.Helper()
	rows, err := f.scheduler().ListSchedules(f.ctx)
	if err != nil || len(rows) != 1 {
		f.t.Fatalf("list schedules: %d rows, %v; want 1", len(rows), err)
	}
	return rows[0]
}

// schedulesRow: a schedule reads back as it was declared, from the list and
// from FireDue: a field that is lost changes what every tick does.
func schedulesRow(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	next := f.now().Add(-time.Second).Truncate(time.Second)
	row := namedSched("nightly", next)
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		berlin = time.UTC // a machine with no zone files
	}
	d := &row.Def
	d.Spec.Loc, d.Input, d.Writer = berlin, []byte(`{"n":17}`), "v1 main.Report"
	d.Misfire, d.Window, d.SkipIfRunning, d.Jitter, d.Revision = workflow.Skip, time.Hour, true, time.Minute, 3
	f.no("put schedule", sc.PutSchedule(f.ctx, row, false))
	due, err := sc.FireDue(f.ctx, 10)
	if err != nil || len(due) != 1 {
		t.Fatalf("FireDue: %d rows, %v; want 1", len(due), err)
	}
	for _, r := range []backend.ScheduleRow{f.schedule(), due[0]} {
		g := r.Def
		f.all("the schedule", r, check{"name", g.Flow == d.Flow && g.Name == d.Name}, check{"spec", g.Spec.Expr == d.Spec.Expr && g.Spec.Loc.String() == berlin.String()},
			check{"input", string(g.Input) == string(d.Input) && g.Writer == d.Writer}, check{"misfire", g.Misfire == d.Misfire && g.Window == d.Window},
			check{"options", g.SkipIfRunning && g.Jitter == d.Jitter}, check{"revision", g.Revision == 3}, check{"hash", r.Hash == row.Hash},
			check{"next", r.Next.Equal(next)}, check{"paused", !r.Paused}, check{"last tick", r.LastTick.IsZero() && r.LastRun == ""})
	}
}

// schedulesTick: Advance records the tick it fired and its run; one that lost
// the race records nothing.
func schedulesTick(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	prev := f.now().Add(-time.Second).Truncate(time.Second)
	next := prev.Add(time.Hour)
	f.no("put schedule", sc.PutSchedule(f.ctx, namedSched("hourly", prev), false))
	for i, run := range []workflow.RunID{"r_first", "r_second"} {
		ok, err := sc.Advance(f.ctx, "sf", "hourly", prev, next, prev, run)
		if err != nil || ok != (i == 0) {
			t.Fatalf("caller %d of one tick: %v, %v", i+1, ok, err)
		}
		if r := f.schedule(); !r.Next.Equal(next) || !r.LastTick.Equal(prev) || r.LastRun != "r_first" {
			t.Fatalf("after the tick the schedule is %+v, want next %v, last tick %v, run r_first", r, next, prev)
		}
	}
	if ok, err := sc.Advance(f.ctx, "sf", "missing", prev, next, prev, "r"); ok || err != nil {
		t.Fatalf("advance of a schedule that is gone: %v, %v; want false", ok, err)
	}
}

// schedulesUpTo: FireDue returns at most n due rows.
func schedulesUpTo(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	for _, n := range []string{"a", "b", "c"} {
		f.no("put schedule", sc.PutSchedule(f.ctx, namedSched(n, f.now().Add(-time.Second)), false))
	}
	for n, want := range map[int]int{2: 2, 10: 3} {
		if got, err := sc.FireDue(f.ctx, n); err != nil || len(got) != want {
			t.Fatalf("FireDue(%d) of 3 due schedules: %v, %v; want %d", n, names(got), err, want)
		}
	}
}

// schedulesDelete: a deleted schedule is gone from the list and fires no more;
// deleting it again is ErrNotFound.
func schedulesDelete(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	for _, n := range []string{"gone", "kept"} {
		f.no("put schedule", sc.PutSchedule(f.ctx, namedSched(n, f.now().Add(-time.Second)), false))
	}
	f.no("delete", sc.DeleteSchedule(f.ctx, "sf", "gone"))
	if r := f.schedule(); r.Def.Name != "kept" {
		t.Fatalf("after the delete the list holds %s, want kept", r.Def.Name)
	}
	if due, err := sc.FireDue(f.ctx, 10); err != nil || len(due) != 1 || due[0].Def.Name != "kept" {
		t.Fatalf("after the delete FireDue returns %v, %v; want kept", names(due), err)
	}
	f.is("delete of a schedule that is gone", sc.DeleteSchedule(f.ctx, "sf", "gone"), journal.ErrNotFound)
}
