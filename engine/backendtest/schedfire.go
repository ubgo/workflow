package backendtest

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("schedules/firedue-skips-paused-and-not-due", schedulesFireDue)
}

// namedSched is a schedule of flow sf called name, next due at next.
func namedSched(name string, next time.Time) backend.ScheduleRow {
	d := workflow.ScheduleDef{Flow: "sf", Name: name, Spec: cron.Spec{Expr: "0 * * * *"}, Input: []byte(`{}`), Revision: 1}
	return backend.ScheduleRow{Def: d, Hash: "h-" + name, Next: next}
}

// names are the schedule names of rows.
func names(rows []backend.ScheduleRow) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.Def.Name
	}
	return out
}

// schedulesFireDue: FireDue returns due rows only, never a paused one;
// PauseSchedule round-trips through ListSchedules and FireDue, and an
// unknown schedule is ErrNotFound.
func schedulesFireDue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	now, _ := f.be.Now(f.ctx)
	for _, r := range []backend.ScheduleRow{namedSched("due", now.Add(-time.Second)), namedSched("later", now.Add(time.Hour))} {
		if err := sc.PutSchedule(f.ctx, r, false); err != nil {
			t.Fatal(err)
		}
	}
	fire := func(want ...string) {
		t.Helper()
		got, err := sc.FireDue(f.ctx, 10)
		if err != nil || len(got) != len(want) || (len(want) == 1 && got[0].Def.Name != want[0]) {
			t.Fatalf("FireDue: %v, %v; want %v", names(got), err, want)
		}
	}
	fire("due")
	if err := sc.PauseSchedule(f.ctx, "sf", "due", true); err != nil {
		t.Fatal(err)
	}
	fire()
	rows, err := sc.ListSchedules(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Def.Name == "due" && !r.Paused || r.Def.Name == "later" && r.Paused {
			t.Fatalf("after pausing due: %s paused %v", r.Def.Name, r.Paused)
		}
	}
	if err := sc.PauseSchedule(f.ctx, "sf", "due", false); err != nil {
		t.Fatal(err)
	}
	fire("due")
	if err := sc.PauseSchedule(f.ctx, "sf", "missing", true); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("pause of an unknown schedule: %v, want ErrNotFound", err)
	}
	if !f.real {
		f.wait(time.Hour)
		if got, err := sc.FireDue(f.ctx, 10); err != nil || len(got) != 2 {
			t.Fatalf("an hour later FireDue: %v, %v; want both", names(got), err)
		}
	}
}
