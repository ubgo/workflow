package backendtest

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("schedules/advance-is-compare-and-set", schedulesAdvance)
	register("schedules/revision-rules", schedulesRevision)
	register("schedules/an-operator-makes-one", schedulesByOperator)
	register("schedules/a-due-row-keeps-its-time", schedulesKeepDue)
}

func (f *fixture) scheduler() backend.Scheduler {
	f.t.Helper()
	f.need(backend.CapSchedules)
	return f.be.(backend.Scheduler)
}

func schedRow(rev int, expr, hash string, next time.Time) backend.ScheduleRow {
	d := workflow.ScheduleDef{Flow: "sc", Name: "nightly", Spec: cron.Spec{Expr: expr}, Input: []byte(`{}`), Revision: rev}
	return backend.ScheduleRow{Def: d, Hash: hash, Next: next}
}

// schedulesAdvance: several callers fire one due tick; exactly one moves
// its next fire time.
func schedulesAdvance(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	now, _ := f.be.Now(f.ctx)
	next := now.Add(-time.Second).Truncate(time.Second)
	if err := sc.PutSchedule(f.ctx, schedRow(1, "* * * * *", "h1", next), false); err != nil {
		t.Fatal(err)
	}
	due, err := sc.FireDue(f.ctx, 10)
	if err != nil || len(due) != 1 {
		t.Fatalf("FireDue: %d rows, %v; want 1", len(due), err)
	}
	var won atomic.Int32
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := sc.Advance(f.ctx, "sc", "nightly", due[0].Next, next.Add(time.Minute), next, "r_tick")
			if err != nil {
				t.Error(err)
			}
			if ok {
				won.Add(1)
			}
		}()
	}
	wg.Wait()
	if won.Load() != 1 {
		t.Fatalf("%d callers moved one tick, want 1", won.Load())
	}
	if due, _ := sc.FireDue(f.ctx, 10); len(due) != 0 {
		t.Fatalf("the moved schedule is still due")
	}
}

// schedulesByOperator: an operator's put of an unknown name makes the row,
// below every declaration, revision 0 too, so code that declares the name later replaces it.
func schedulesByOperator(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc, next := f.scheduler(), f.now().Add(time.Hour)
	f.no("an operator's new schedule", sc.PutSchedule(f.ctx, schedRow(7, "0 5 * * *", "op", next), true))
	if r := f.schedule(); r.Def.Revision != 0 || r.Def.Spec.Expr != "0 5 * * *" {
		t.Fatalf("the row: revision %d, %q", r.Def.Revision, r.Def.Spec.Expr)
	}
	f.no("code declares it", sc.PutSchedule(f.ctx, schedRow(0, "0 2 * * *", "h1", next), false))
	if r := f.schedule(); r.Def.Revision != 0 || r.Def.Spec.Expr != "0 2 * * *" || r.Hash != "h1" {
		t.Fatalf("code did not replace the operator's row: %+v", r)
	}
}

// schedulesKeepDue: a row that is due when it is replaced keeps its fire
// time, so the tick a deploy missed is still found; one not due takes the new.
func schedulesKeepDue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc, missed, later := f.scheduler(), f.now().Add(-time.Minute).Truncate(time.Second), f.now().Add(time.Hour).Truncate(time.Second)
	f.no("declare", sc.PutSchedule(f.ctx, schedRow(1, "0 2 * * *", "h1", missed), false))
	for rev, op := range map[int]bool{0: true, 2: false} {
		f.no("replace", sc.PutSchedule(f.ctx, schedRow(rev, "0 3 * * *", "h2", later), op))
		if r := f.schedule(); !r.Next.Equal(missed) || r.Def.Spec.Expr != "0 3 * * *" {
			t.Fatalf("a due row replaced (operator %v): next %v, %q; want its due time %v and the new spec", op, r.Next, r.Def.Spec.Expr, missed)
		}
	}
	if ok, err := sc.Advance(f.ctx, "sc", "nightly", missed, later, time.Time{}, ""); !ok || err != nil {
		t.Fatalf("advance: %v, %v", ok, err)
	}
	f.no("replace", sc.PutSchedule(f.ctx, schedRow(3, "0 4 * * *", "h3", later.Add(time.Hour)), false))
	if r := f.schedule(); !r.Next.Equal(later.Add(time.Hour)) {
		t.Fatalf("a row not due kept its time %v", r.Next)
	}
}

// schedulesRevision: code writes a row only under a higher revision, writes
// nothing under a lower one, and refuses an equal one with another hash; an
// operator's put keeps the revision and the hash.
func schedulesRevision(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	now, _ := f.be.Now(f.ctx)
	put := func(r backend.ScheduleRow, op bool) error { return sc.PutSchedule(f.ctx, r, op) }
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(put(schedRow(2, "0 2 * * *", "h2", now), false))
	must(put(schedRow(1, "0 1 * * *", "h1", now), false)) // lower: nothing written
	if err := put(schedRow(2, "0 3 * * *", "h2b", now), false); !errors.Is(err, journal.ErrMisuse) {
		t.Fatalf("equal revision, other declaration: %v, want ErrMisuse", err)
	}
	must(put(schedRow(2, "0 2 * * *", "h2", now), false)) // the same declaration again: fine
	must(put(schedRow(0, "0 5 * * *", "op", now), true))  // an operator's change
	must(put(schedRow(2, "0 2 * * *", "h2", now), false)) // a restart of the same build keeps it
	rows, err := sc.ListSchedules(f.ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("list: %d rows, %v", len(rows), err)
	}
	r := rows[0]
	if r.Def.Spec.Expr != "0 5 * * *" || r.Def.Revision != 2 || r.Hash != "h2" {
		t.Fatalf("row %q rev %d hash %q, want the operator's spec under revision 2 and hash h2", r.Def.Spec.Expr, r.Def.Revision, r.Hash)
	}
	must(put(schedRow(3, "0 4 * * *", "h3", now), false)) // higher: replaces
	rows, _ = sc.ListSchedules(f.ctx)
	if rows[0].Def.Spec.Expr != "0 4 * * *" || rows[0].Def.Revision != 3 {
		t.Fatalf("a higher revision did not replace the row: %+v", rows[0].Def)
	}
}
