package backendtest

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("schedules/advance-is-compare-and-set", schedulesAdvance)
	register("schedules/revision-rules", schedulesRevision)
}

func (f *fixture) scheduler() engine.Scheduler {
	f.t.Helper()
	f.need(engine.CapSchedules)
	return f.be.(engine.Scheduler)
}

func schedRow(rev int, expr, hash string, next time.Time) engine.ScheduleRow {
	d := workflow.ScheduleDef{Flow: "sc", Name: "nightly", Spec: cron.Spec{Expr: expr}, Input: []byte(`{}`), Revision: rev}
	return engine.ScheduleRow{Def: d, Hash: hash, Next: next}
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

// schedulesRevision: code writes a row only under a higher revision, writes
// nothing under a lower one, and refuses an equal one with another hash; an
// operator's put keeps the revision and the hash.
func schedulesRevision(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	now, _ := f.be.Now(f.ctx)
	put := func(r engine.ScheduleRow, op bool) error { return sc.PutSchedule(f.ctx, r, op) }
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
