package backendtest

import (
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var scheduleCases = []testCase{
	{"schedules/row-keeps-every-field", schedulesRow},
	{"schedules/a-zone-means-the-same-hours", schedulesZones},
	{"schedules/revision-rules", schedulesRevision},
	{"schedules/an-operator-makes-one", schedulesByOperator},
	{"schedules/advance-is-compare-and-set", schedulesAdvance},
	{"schedules/advance-records-the-tick", schedulesTick},
	{"schedules/a-due-row-keeps-its-time", schedulesKeepDue},
	{"schedules/a-change-during-a-tick-counts", schedulesChangedDuringTick},
	{"schedules/as-seen-until-paused-changed-moved-or-gone", schedulesAsSeen},
	{"schedules/firedue-skips-paused-and-not-due", schedulesFireDue},
	{"schedules/firedue-up-to-n", schedulesUpTo},
	{"schedules/firedue-longest-due-first", schedulesOldestFirst},
	{"schedules/delete", schedulesDelete},
}

// schedRow is the schedule "nightly" of a flow, with its revision, its cron
// expression, the hash of its declaration and its next time.
func schedRow(rev int, expr, hash string, next time.Time) backend.ScheduleRow {
	d := workflow.ScheduleDef{Flow: "sc", Name: "nightly", Spec: cron.Spec{Expr: expr}, Input: []byte(`{}`), Revision: rev}
	return backend.ScheduleRow{Def: d, Hash: hash, Next: next}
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
	f.noErr("put schedule", sc.PutSchedule(f.ctx, row, false))
	due, err := sc.FireDue(f.ctx, 10)
	if err != nil || len(due) != 1 {
		t.Fatalf("FireDue: %d rows, %v; want 1", len(due), err)
	}
	for _, r := range []backend.ScheduleRow{f.schedule(), due[0]} {
		g := r.Def
		f.check("the schedule", r, fact{"name", g.Flow == d.Flow && g.Name == d.Name}, fact{"spec", g.Spec.Expr == d.Spec.Expr && g.Spec.Loc.String() == berlin.String()},
			fact{"input", string(g.Input) == string(d.Input) && g.Writer == d.Writer}, fact{"misfire", g.Misfire == d.Misfire && g.Window == d.Window},
			fact{"options", g.SkipIfRunning && g.Jitter == d.Jitter}, fact{"revision", g.Revision == 3}, fact{"hash", r.Hash == row.Hash},
			fact{"next", r.Next.Equal(next)}, fact{"paused", !r.Paused}, fact{"last tick", r.LastTick.IsZero() && r.LastRun == ""})
	}
}

// schedulesZones: the zone a schedule was declared in is the one that reads back,
// so its ticks stay at the same hours on both sides of a change to summer time. A
// fixed zone has none, also when it is named like one that has.
func schedulesZones(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	zones := map[string]*time.Location{
		"none":     nil,
		"utc":      time.UTC,
		"fixed":    time.FixedZone("CET", 3600),
		"own-name": time.FixedZone("east", 5*3600+1800),
	}
	if berlin, err := time.LoadLocation("Europe/Berlin"); err == nil { // else a machine with no zone files
		zones["summer"] = berlin
	}
	nine, err := cron.Parse("0 9 * * *")
	if err != nil {
		t.Fatal(err)
	}
	for name, loc := range zones {
		row := namedSched(name, f.now().Add(-time.Second))
		row.Def.Spec = cron.Spec{Expr: "0 9 * * *", Loc: loc}
		f.noErr("put schedule", sc.PutSchedule(f.ctx, row, false))
	}
	listed, err := sc.ListSchedules(f.ctx)
	f.noErr("list schedules", err)
	due, err := sc.FireDue(f.ctx, 10)
	f.noErr("due schedules", err)
	if len(listed) != len(zones) || len(due) != len(zones) {
		t.Fatalf("%d schedules listed and %d due, want %d", len(listed), len(due), len(zones))
	}
	zone := func(loc *time.Location) *time.Location {
		if loc == nil {
			return time.UTC
		}
		return loc
	}
	for _, r := range append(listed, due...) {
		for _, month := range []time.Month{time.January, time.July} {
			from := time.Date(2027, month, 1, 12, 0, 0, 0, time.UTC)
			got, want := nine.Next(from, zone(r.Def.Spec.Loc)), nine.Next(from, zone(zones[r.Def.Name]))
			if !got.Equal(want) {
				t.Errorf("schedule %q in the zone %v: the tick after %v is at %v, want %v", r.Def.Name, r.Def.Spec.Loc, from, got.UTC(), want.UTC())
			}
		}
	}
}

// schedulesRevision: a declaration from code replaces the row only with a higher
// revision. A lower one writes nothing, and an equal one with another hash is
// refused. A put by an operator keeps the revision and the hash.
func schedulesRevision(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	now := f.now()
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

// schedulesByOperator: an operator may make a schedule that no code declares.
// The row is below every declaration, one of revision 0 too, so code that
// declares the name later replaces it.
func schedulesByOperator(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc, next := f.scheduler(), f.now().Add(time.Hour)
	f.noErr("an operator's new schedule", sc.PutSchedule(f.ctx, schedRow(7, "0 5 * * *", "op", next), true))
	if r := f.schedule(); r.Def.Revision != 0 || r.Def.Spec.Expr != "0 5 * * *" {
		t.Fatalf("the row: revision %d, %q", r.Def.Revision, r.Def.Spec.Expr)
	}
	f.noErr("code declares it", sc.PutSchedule(f.ctx, schedRow(0, "0 2 * * *", "h1", next), false))
	if r := f.schedule(); r.Def.Revision != 0 || r.Def.Spec.Expr != "0 2 * * *" || r.Hash != "h1" {
		t.Fatalf("code did not replace the operator's row: %+v", r)
	}
}

// schedulesAdvance: several callers fire one due tick; exactly one moves
// its next fire time.
func schedulesAdvance(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	now := f.now()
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
			ok, err := sc.Advance(f.ctx, due[0], next.Add(time.Minute), next, "r_tick")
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

// schedulesTick: Advance records the tick it fired and its run; one that lost
// the race records nothing.
func schedulesTick(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	prev := f.now().Add(-time.Second).Truncate(time.Second)
	next := prev.Add(time.Hour)
	f.noErr("put schedule", sc.PutSchedule(f.ctx, namedSched("hourly", prev), false))
	seen := f.schedule()
	for i, run := range []workflow.RunID{"r_first", "r_second"} {
		ok, err := sc.Advance(f.ctx, seen, next, prev, run)
		if err != nil || ok != (i == 0) {
			t.Fatalf("caller %d of one tick: %v, %v", i+1, ok, err)
		}
		if r := f.schedule(); !r.Next.Equal(next) || !r.LastTick.Equal(prev) || r.LastRun != "r_first" {
			t.Fatalf("after the tick the schedule is %+v, want next %v, last tick %v, run r_first", r, next, prev)
		}
	}
	seen.Def.Name = "missing"
	if ok, err := sc.Advance(f.ctx, seen, next, prev, "r"); ok || err != nil {
		t.Fatalf("advance of a schedule that is gone: %v, %v; want false", ok, err)
	}
}

// schedulesKeepDue: a row that is due when it is replaced keeps its time, so a
// tick that came due during a deploy still fires. A row that is not due takes
// the new time.
func schedulesKeepDue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc, missed, later := f.scheduler(), f.now().Add(-time.Minute).Truncate(time.Second), f.now().Add(time.Hour).Truncate(time.Second)
	f.noErr("declare", sc.PutSchedule(f.ctx, schedRow(1, "0 2 * * *", "h1", missed), false))
	for rev, op := range map[int]bool{0: true, 2: false} {
		f.noErr("replace", sc.PutSchedule(f.ctx, schedRow(rev, "0 3 * * *", "h2", later), op))
		if r := f.schedule(); !r.Next.Equal(missed) || r.Def.Spec.Expr != "0 3 * * *" {
			t.Fatalf("a due row replaced (operator %v): next %v, %q; want its due time %v and the new spec", op, r.Next, r.Def.Spec.Expr, missed)
		}
	}
	if ok, err := sc.Advance(f.ctx, f.schedule(), later, time.Time{}, ""); !ok || err != nil {
		t.Fatalf("advance: %v, %v", ok, err)
	}
	f.noErr("replace", sc.PutSchedule(f.ctx, schedRow(3, "0 4 * * *", "h3", later.Add(time.Hour)), false))
	if r := f.schedule(); !r.Next.Equal(later.Add(time.Hour)) {
		t.Fatalf("a row not due kept its time %v", r.Next)
	}
}

// schedulesChangedDuringTick: a worker that read a due schedule before somebody
// changed it does not move it: its next time comes from the old definition. The
// schedule stays due, and whoever reads it as it is now moves it.
func schedulesChangedDuringTick(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc, tick, next := f.scheduler(), f.now().Add(-time.Second).Truncate(time.Second), f.now().Add(time.Hour).Truncate(time.Second)
	f.noErr("declare", sc.PutSchedule(f.ctx, schedRow(1, "0 2 * * *", "h1", tick), false))
	for rev, op := range map[int]bool{0: true, 2: false} {
		seen := f.schedule()
		f.noErr("change", sc.PutSchedule(f.ctx, schedRow(rev, "0 3 * * *", "h2", next), op))
		if ok, err := sc.Advance(f.ctx, seen, next.Add(time.Minute), tick, "r_tick"); ok || err != nil {
			t.Fatalf("advance of a schedule changed since it was read (operator %v): %v, %v; want false", op, ok, err)
		}
		if r := f.schedule(); !r.Next.Equal(tick) || !r.LastTick.IsZero() || r.LastRun != "" {
			t.Fatalf("after the refused advance (operator %v) the schedule is %+v; want it as it was, due at %v", op, r, tick)
		}
	}
	due, err := sc.FireDue(f.ctx, 10)
	if err != nil || len(due) != 1 || due[0].Def.Spec.Expr != "0 3 * * *" {
		t.Fatalf("FireDue: %+v, %v; want the changed schedule", due, err)
	}
	if ok, err := sc.Advance(f.ctx, due[0], next, tick, "r_tick"); !ok || err != nil {
		t.Fatalf("advance of the changed schedule: %v, %v", ok, err)
	}
	if r := f.schedule(); !r.Next.Equal(next) || !r.LastTick.Equal(tick) {
		t.Fatalf("after its tick the changed schedule is %+v, want next %v", r, next)
	}
}

// schedulesAsSeen: AsSeen is true for a due row as it was read, and false once the
// schedule is paused, changed, moved on or gone. The end of a pause makes it true again,
// and a pause does not keep Advance from saving a tick that had started.
func schedulesAsSeen(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc, tick, next := f.scheduler(), f.now().Add(-time.Second).Truncate(time.Second), f.now().Add(time.Hour).Truncate(time.Second)
	asSeen := func(when string, seen backend.ScheduleRow, want bool) {
		t.Helper()
		if got, err := sc.AsSeen(f.ctx, seen); err != nil || got != want {
			t.Fatalf("%s AsSeen is %v, %v; want %v", when, got, err, want)
		}
	}
	f.noErr("declare", sc.PutSchedule(f.ctx, schedRow(1, "0 2 * * *", "h1", tick), false))
	seen := f.schedule()
	asSeen("as it was read", seen, true)
	f.noErr("pause", sc.SetSchedulePaused(f.ctx, "sc", "nightly", true))
	asSeen("paused", seen, false)
	f.noErr("end the pause", sc.SetSchedulePaused(f.ctx, "sc", "nightly", false))
	asSeen("after the pause", seen, true)
	f.noErr("change", sc.PutSchedule(f.ctx, schedRow(0, "0 3 * * *", "", next), true))
	asSeen("changed", seen, false)
	seen = f.schedule()
	asSeen("read again", seen, true)
	f.noErr("pause", sc.SetSchedulePaused(f.ctx, "sc", "nightly", true))
	if ok, err := sc.Advance(f.ctx, seen, next, tick, "r_tick"); !ok || err != nil {
		t.Fatalf("advance of a schedule paused during its tick: %v, %v; want true", ok, err)
	}
	f.noErr("end the pause", sc.SetSchedulePaused(f.ctx, "sc", "nightly", false))
	asSeen("moved on", seen, false)
	seen = f.schedule()
	f.noErr("delete", sc.DeleteSchedule(f.ctx, "sc", "nightly"))
	asSeen("gone", seen, false)
}

// schedulesFireDue: FireDue returns only rows that are due, and never a paused
// one. ListSchedules says which are paused, and a row that is unpaused fires
// again. A pause of an unknown schedule is ErrNotFound.
func schedulesFireDue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	now := f.now()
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
	if err := sc.SetSchedulePaused(f.ctx, "sf", "due", true); err != nil {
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
	if err := sc.SetSchedulePaused(f.ctx, "sf", "due", false); err != nil {
		t.Fatal(err)
	}
	fire("due")
	if err := sc.SetSchedulePaused(f.ctx, "sf", "missing", true); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("pause of an unknown schedule: %v, want ErrNotFound", err)
	}
	f.wait(time.Hour)
	if got, err := sc.FireDue(f.ctx, 10); err != nil || len(got) != 2 {
		t.Fatalf("an hour later FireDue: %v, %v; want both", names(got), err)
	}
}

// schedulesUpTo: FireDue returns at most n due rows, each once, and one that did not
// fit comes once those before it have moved on.
func schedulesUpTo(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	due := f.now().Add(-time.Second)
	for _, n := range []string{"a", "b", "c"} {
		f.noErr("put schedule", sc.PutSchedule(f.ctx, namedSched(n, due), false))
	}
	fire := func(n int, want ...string) {
		t.Helper()
		got, err := sc.FireDue(f.ctx, n)
		if all := slices.Sorted(slices.Values(names(got))); err != nil || !slices.Equal(all, want) {
			t.Fatalf("FireDue(%d): %v, %v; want %v", n, all, err, want)
		}
	}
	fire(10, "a", "b", "c")
	first, err := sc.FireDue(f.ctx, 2)
	if err != nil || len(first) != 2 {
		t.Fatalf("FireDue(2) of 3 due schedules: %v, %v; want 2", names(first), err)
	}
	left := []string{"a", "b", "c"}
	for _, r := range first {
		left = slices.DeleteFunc(left, func(n string) bool { return n == r.Def.Name })
		if ok, err := sc.Advance(f.ctx, r, f.now().Add(time.Hour), r.Next, "r_tick"); !ok || err != nil {
			t.Fatalf("advance %s: %v, %v", r.Def.Name, ok, err)
		}
	}
	if len(left) != 1 {
		t.Fatalf("FireDue(2) returned one schedule twice: %v", names(first))
	}
	fire(2, left...)
}

// schedulesDelete: a deleted schedule is gone from the list and fires no more;
// deleting it again is ErrNotFound.
func schedulesDelete(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	for _, n := range []string{"gone", "kept"} {
		f.noErr("put schedule", sc.PutSchedule(f.ctx, namedSched(n, f.now().Add(-time.Second)), false))
	}
	f.noErr("delete", sc.DeleteSchedule(f.ctx, "sf", "gone"))
	if r := f.schedule(); r.Def.Name != "kept" {
		t.Fatalf("after the delete the list holds %s, want kept", r.Def.Name)
	}
	if due, err := sc.FireDue(f.ctx, 10); err != nil || len(due) != 1 || due[0].Def.Name != "kept" {
		t.Fatalf("after the delete FireDue returns %v, %v; want kept", names(due), err)
	}
	f.wantErr("delete of a schedule that is gone", sc.DeleteSchedule(f.ctx, "sf", "gone"), journal.ErrNotFound)
}

// schedulesOldestFirst: FireDue gives the schedules that are due longest first, so one
// with a late name waits no longer than the others when more are due than it may give.
func schedulesOldestFirst(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	now := f.now()
	for n, since := range map[string]time.Duration{"c": time.Hour, "d": time.Minute, "b": time.Minute, "a": time.Second} {
		f.noErr("put schedule", sc.PutSchedule(f.ctx, namedSched(n, now.Add(-since)), false))
	}
	for n := 1; n <= 4; n++ {
		got, err := sc.FireDue(f.ctx, n)
		if want := []string{"c", "b", "d", "a"}[:n]; err != nil || !slices.Equal(names(got), want) {
			t.Fatalf("FireDue(%d): %v, %v; want %v", n, names(got), err, want)
		}
	}
}
