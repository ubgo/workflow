package enginetest_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// logged is a logger into b.
func logged(b *bytes.Buffer) sqlstore.Option {
	return sqlstore.WithLogger(slog.New(slog.NewTextHandler(b, nil)))
}

// TestAnUnreadableScheduleStopsNoOther: two of four due schedules have a def this
// release cannot read, one of a newer release and one in a zone nobody knows. The
// others are due, also when fewer are asked for than there are bad ones before
// them. The bad ones are named in the log and by the list, keep their time, can be
// paused, and are mended by a new declaration.
func TestAnUnreadableScheduleStopsNoOther(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		var log bytes.Buffer
		r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)), logged(&log))
		past := r.clk.Now().Add(-time.Minute)
		sched := func(name string) backend.ScheduleRow {
			return backend.ScheduleRow{Hash: "h-" + name, Next: past,
				Def: workflow.ScheduleDef{Flow: "f", Name: name, Spec: cron.Spec{Expr: "0 * * * *"}, Input: []byte(`{}`), Revision: 1}}
		}
		for _, name := range []string{"a-newer", "b-nowhere", "c", "d"} {
			if err := r.be.PutSchedule(r.ctx, sched(name), false); err != nil {
				t.Fatal(err)
			}
		}
		for name, def := range map[string]string{
			"a-newer":   `{"flow":"f","name":"a-newer","expr":["0 * * * *"]}`,
			"b-nowhere": `{"flow":"f","name":"b-nowhere","expr":"0 * * * *","zone":"Mars/Olympus"}`,
		} {
			q := "UPDATE " + e.Table(r.loc, "schedules") + " SET def = " + ph(e, 1) + " WHERE name = " + ph(e, 2)
			if _, err := r.s.DB().ExecContext(r.ctx, q, def, name); err != nil {
				t.Fatal(err)
			}
		}
		for n, want := range map[int][]string{1: {"c"}, 2: {"c", "d"}, 10: {"c", "d"}, 0: nil, -1: nil} {
			rows, err := r.be.FireDue(r.ctx, n)
			if got := schedNames(rows); err != nil || !slices.Equal(got, want) {
				t.Errorf("FireDue(%d): %v, %v; want %v", n, got, err, want)
			}
		}
		if !strings.Contains(log.String(), "a-newer") || !strings.Contains(log.String(), "b-nowhere") {
			t.Errorf("the log does not name them: %s", log.String())
		}
		rows, err := r.be.ListSchedules(r.ctx)
		var damaged *backend.DamagedError
		if !errors.As(err, &damaged) || !slices.Equal(damaged.Names, []string{"f/a-newer", "f/b-nowhere"}) || !errors.Is(err, cron.ErrZone) {
			t.Errorf("the list answers %v, want the names of both", err)
		}
		if got := schedNames(rows); !slices.Equal(got, []string{"c", "d"}) {
			t.Errorf("the list has %v, want the good ones", got)
		}
		if err := r.be.SetSchedulePaused(r.ctx, "f", "a-newer", true); err != nil {
			t.Error(err)
		}
		if n := r.count("SELECT COUNT(*) FROM " + e.Table(r.loc, "schedules") + " WHERE paused = 1 AND name = 'a-newer'"); n != 1 {
			t.Error("the schedule that cannot be read is not paused")
		}
		if err := r.be.SetSchedulePaused(r.ctx, "f", "a-newer", false); err != nil {
			t.Error(err)
		}
		for _, name := range []string{"a-newer", "b-nowhere"} {
			again := sched(name)
			again.Next = r.clk.Now().Add(time.Hour)
			if err := r.be.PutSchedule(r.ctx, again, false); err != nil { // the same declaration: writes nothing
				t.Error(err)
			}
			again.Def.Revision, again.Hash = 2, "h2"
			if err := r.be.PutSchedule(r.ctx, again, false); err != nil {
				t.Error(err)
			}
		}
		rows, err = r.be.FireDue(r.ctx, 10)
		if err != nil || len(rows) != 4 || !rows[0].Next.Equal(past) || !rows[1].Next.Equal(past) {
			t.Errorf("declared again: %v, %v; want all four due, at the time they had", schedNames(rows), err)
		}
	})
}

// TestRowsOfANewerReleaseStayAsTheyAre: a run, a schedule and a flow were saved in a higher
// format, with something in it that this release does not know. It leaves each as it is, also
// where all the rest can be read, and works them once the format is its own.
func TestRowsOfANewerReleaseStayAsTheyAre(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		var log bytes.Buffer
		r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)), logged(&log))
		r.claim(0, "new", "plan") // makes the rows of both flows
		inNewFlow, newRun, other := r.create("new"), r.create("plan"), r.create("plan")
		sched := backend.ScheduleRow{Hash: "h", Next: r.clk.Now().Add(-time.Minute),
			Def: workflow.ScheduleDef{Flow: "plan", Name: "newer", Spec: cron.Spec{Expr: "0 * * * *"}, Input: []byte(`{}`), Revision: 1}}
		if err := r.be.PutSchedule(r.ctx, sched, false); err != nil {
			t.Fatal(err)
		}
		cells := []struct{ table, col, where, key string }{
			{"runs", "state", "id", string(newRun)},
			{"schedules", "def", "name", "newer"},
			{"flows", "defaults", "name", "new"},
		}
		read := func(i int) (saved []byte) {
			c := cells[i]
			q := "SELECT " + c.col + " FROM " + e.Table(r.loc, c.table) + " WHERE " + c.where + " = " + ph(e, 1)
			if err := r.s.DB().QueryRowContext(r.ctx, q, c.key).Scan(&saved); err != nil {
				t.Fatal(err)
			}
			return saved
		}
		format := func(i int, from, to string) []byte {
			c, was := cells[i], read(i)
			now := bytes.Replace(bytes.Replace(was, []byte(`"schema":`+from), []byte(`"schema":`+to), 1), []byte(`"Schema":`+from), []byte(`"Schema":`+to), 1)
			if bytes.Equal(was, now) {
				t.Fatalf("setting: %s has no format %s: %s", c.table, from, was)
			}
			var arg any = now
			if c.table != "runs" { // text, not bytes
				arg = string(now)
			}
			q := "UPDATE " + e.Table(r.loc, c.table) + " SET " + c.col + " = " + ph(e, 1) + " WHERE " + c.where + " = " + ph(e, 2)
			if _, err := r.s.DB().ExecContext(r.ctx, q, arg, c.key); err != nil {
				t.Fatal(err)
			}
			return now
		}
		var newer [][]byte
		for i := range cells {
			newer = append(newer, format(i, "1", "2"))
		}

		cs, _, err := r.be.Claim(r.ctx, claimBy("n", time.Minute, 5, "new", "plan"))
		if err != nil || len(cs) != 1 || cs[0].Row.ID != other {
			t.Fatalf("claimed %d runs, %v; want the one that this release saved", len(cs), err)
		}
		r.finish(cs[0])
		if rows, err := r.be.FireDue(r.ctx, 10); err != nil || len(rows) != 0 {
			t.Errorf("due are %v, %v; want none", schedNames(rows), err)
		}
		if _, err := r.be.AcquireForOperator(r.ctx, newRun); err == nil || !strings.Contains(err.Error(), "format 2") {
			t.Errorf("an operator takes the run: %v, want that it cannot be read", err)
		}
		for i, c := range cells {
			if got := read(i); !bytes.Equal(got, newer[i]) {
				t.Errorf("the row of %s was written: %s, want %s", c.table, got, newer[i])
			}
		}
		if got := log.String(); !strings.Contains(got, string(newRun)) || !strings.Contains(got, "schedule=newer") || !strings.Contains(got, "flow=new") {
			t.Errorf("the log does not name all three: %s", got)
		}

		for i := range cells {
			format(i, "2", "1")
		}
		r.clk.Advance(2 * time.Minute) // a run that was passed over is looked at again a minute later
		cs, _, err = r.be.Claim(r.ctx, claimBy("n2", time.Minute, 5, "new", "plan"))
		got := []workflow.RunID{}
		for _, c := range cs {
			got = append(got, c.Row.ID)
		}
		if err != nil || !slices.Contains(got, inNewFlow) || !slices.Contains(got, newRun) {
			t.Errorf("in its own format it claims %v, %v; want %s and %s", got, err, inNewFlow, newRun)
		}
		if rows, err := r.be.FireDue(r.ctx, 10); err != nil || len(rows) != 1 {
			t.Errorf("in its own format due are %v, %v; want the schedule", schedNames(rows), err)
		}
	})
}

func schedNames(rows []backend.ScheduleRow) (out []string) {
	for _, r := range rows {
		out = append(out, r.Def.Name)
	}
	return out
}

// TestAnUnreadableWorkerStopsNoClaim: the row of a worker of a newer release
// cannot be read. The flow's other workers still claim, and the version settings
// and the live versions can be read.
func TestAnUnreadableWorkerStopsNoClaim(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		var log bytes.Buffer
		r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)), logged(&log))
		if _, _, err := r.be.Claim(r.ctx, claimBy("newer", time.Minute, 0, "plan")); err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+e.Table(r.loc, "flow_nodes")+` SET served = '{"Versions":"all"}' WHERE node = 'newer'`); err != nil {
			t.Fatal(err)
		}
		id := r.create("plan")
		if cs := r.claim(1, "plan"); len(cs) != 1 || cs[0].Row.ID != id {
			t.Fatalf("claimed %d runs, want the one", len(cs))
		}
		if v, err := r.be.FlowVersion(r.ctx, backend.FlowVersionOp{Flow: "plan"}); err != nil || v.Current != 1 {
			t.Errorf("the flow's versions: %+v, %v", v, err)
		}
		if live, err := r.be.Versions(r.ctx); err != nil || len(live) != 1 || !live[0].Served {
			t.Errorf("the live versions: %+v, %v", live, err)
		}
		if !strings.Contains(log.String(), "newer") {
			t.Errorf("the log does not name the worker: %s", log.String())
		}
	})
}

// spoil makes the saved state of a run something that is no JSON.
func (r *rig) spoil(id workflow.RunID) {
	r.t.Helper()
	q := "UPDATE " + r.e.Table(r.loc, "runs") + " SET state = " + ph(r.e, 1) + " WHERE id = " + ph(r.e, 2)
	if _, err := r.s.DB().ExecContext(r.ctx, q, []byte("{"), string(id)); err != nil {
		r.t.Fatal(err)
	}
}

// damagedIs fails the test unless err names exactly these runs as damaged.
func damagedIs(t *testing.T, what string, err error, want ...workflow.RunID) {
	t.Helper()
	var damaged *backend.DamagedError
	if !errors.As(err, &damaged) || !slices.Equal(damaged.Names, names(want)) {
		t.Errorf("%s answers %v, want the damaged runs %v", what, err, want)
	}
}

// TestAnUnreadableFlowStopsNoOther: the row of one flow cannot be read. A worker that
// serves it and another flow claims the runs of the other, and those of the first once
// its row is mended.
func TestAnUnreadableFlowStopsNoOther(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		var log bytes.Buffer
		r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)), logged(&log))
		r.claim(0, "bad", "plan") // makes both rows
		id, stuck := r.create("plan"), r.create("bad")
		for _, col := range []string{"defaults", "vlog"} {
			var was string
			table := e.Table(r.loc, "flows")
			if err := r.s.DB().QueryRowContext(r.ctx, "SELECT "+col+" FROM "+table+" WHERE name = 'bad'").Scan(&was); err != nil {
				t.Fatal(err)
			}
			set := func(to string) {
				if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+table+" SET "+col+" = "+ph(e, 1)+" WHERE name = 'bad'", to); err != nil {
					t.Fatal(err)
				}
			}
			set("[")
			req := claimBy("n-"+col, time.Minute, 5, "bad", "plan")
			cs, _, err := r.be.Claim(r.ctx, req)
			if err != nil || len(cs) != 1 || cs[0].Row.ID != id {
				t.Fatalf("%s: claimed %d runs, %v; want the one of the other flow", col, len(cs), err)
			}
			if len(req.Flows) != 2 {
				t.Errorf("%s: the claim changed the flows of the caller: %v", col, req.Flows)
			}
			r.finish(cs[0])
			id = r.create("plan")
			set(was)
		}
		if n := strings.Count(log.String(), "flow=bad"); n != 1 {
			t.Errorf("the log names the flow %d times, want once: %s", n, log.String())
		}
		cs, _, err := r.be.Claim(r.ctx, claimBy("n-vlog", time.Minute, 5, "bad", "plan"))
		if err != nil || !slices.ContainsFunc(cs, func(c backend.Claimed) bool { return c.Row.ID == stuck }) {
			t.Errorf("the row is mended: claimed %d runs, %v; want the flow's own too", len(cs), err)
		}
	})
}

// TestAnUnreadableRunStopsNoList: a list goes past the runs it cannot read, names each
// once, and gives the others in full pages.
func TestAnUnreadableRunStopsNoList(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)))
		var ids []workflow.RunID
		for range 7 {
			nr := queryRun(map[string]string{"team": "a"})
			r.add(nr)
			ids = append(ids, nr.ID)
		}
		slices.Sort(ids)
		bad, good := []workflow.RunID{ids[0], ids[3], ids[6]}, []workflow.RunID{ids[1], ids[2], ids[4], ids[5]}
		for _, id := range bad {
			r.spoil(id)
		}
		for _, q := range []backend.RunQuery{{Flow: "q"}, {Labels: map[string]string{"team": "a"}}} {
			page, err := r.be.Query(r.ctx, q)
			damagedIs(t, "the list", err, bad...)
			if got := rowIDs(page.Runs); !slices.Equal(got, good) || page.Next != "" {
				t.Errorf("the list has %v, next %q; want %v", got, page.Next, good)
			}
			for limit := 1; limit <= 5; limit++ {
				q.Limit, q.After = limit, ""
				var runs []workflow.RunID
				var named []string
				for {
					page, err := r.be.Query(r.ctx, q)
					var damaged *backend.DamagedError
					if errors.As(err, &damaged) {
						named = append(named, damaged.Names...)
					} else if err != nil {
						t.Fatal(err)
					}
					runs = append(runs, rowIDs(page.Runs)...)
					if page.Next == "" {
						break
					}
					q.After = page.Next
				}
				if !slices.Equal(runs, good) || !slices.Equal(named, names(bad)) {
					t.Errorf("pages of %d: the runs %v and damaged %v; want %v and %v", limit, runs, named, good, bad)
				}
			}
			q.Limit, q.After = 0, ""
		}
	})
}

func names(ids []workflow.RunID) (out []string) {
	for _, id := range ids {
		out = append(out, string(id))
	}
	return out
}

func rowIDs(rows []backend.RunRow) (ids []workflow.RunID) {
	for _, r := range rows {
		ids = append(ids, r.ID)
	}
	return ids
}

// TestAnUnreadableRunStopsNoCancelOfOthers: a cancel of every match ends all the runs
// that can be read, and names those that cannot, also a good run whose parent is one.
func TestAnUnreadableRunStopsNoCancelOfOthers(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		parent := r.running(nil)
		putChildCall(t, r.ctx, r.be, parent, "c#0", journal.KindCall)
		child := childRun(parent, "c#0", "of-the-bad-one", 0, 0)
		child.Flow = "kids"
		r.add(child)
		damaged := r.create("kids")
		r.spoil(parent.Row.ID)
		r.spoil(damaged)
		want := []workflow.RunID{child.ID, damaged}
		slices.Sort(want)

		for range 3 {
			r.create("kids")
		}
		n, cs, err := r.be.CancelMatching(r.ctx, backend.RunQuery{Flow: "kids"})
		damagedIs(t, "the backend's cancel", err, want...)
		if n != 3 || len(cs) != 3 || r.countRuns("status = 'cancelled'") != 3 {
			t.Errorf("cancelled %d runs with %d changes, want the 3 good ones", n, len(cs))
		}

		for range 3 {
			r.create("kids")
		}
		n, err = engine.New(r.be, engine.Logger(nil)).CancelMatching(r.ctx, backend.RunQuery{Flow: "kids"})
		damagedIs(t, "the engine's cancel", err, want...)
		_, err = r.be.Cancel(r.ctx, child.ID)
		damagedIs(t, "a cancel of the bad run's child", err, parent.Row.ID)
		if n != 3 || r.countRuns("status = 'cancelled'") != 6 {
			t.Errorf("the engine cancelled %d runs, want the 3 good ones", n)
		}
	})
}

// TestADamagedRunStopsNoMoveOfTheOthers: one of three runs of a version cannot be
// read. MoveMatching moves the two others, and its error names the damaged one.
func TestADamagedRunStopsNoMoveOfTheOthers(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, limited(t, time.Minute), e, clock.NewFake(time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)))
		ids := []workflow.RunID{r.create("plan"), r.create("plan"), r.create("plan")}
		slices.Sort(ids)
		r.spoil(ids[0])
		n, err := r.be.MoveMatching(r.ctx, backend.MoveFilter{Flow: "plan", Pin: 1}, 2, 10)
		if n != 2 {
			t.Errorf("moved %d runs, want the 2 that can be read (%v)", n, err)
		}
		if err == nil || !strings.Contains(err.Error(), string(ids[0])) {
			t.Errorf("the error %v does not name the damaged run %s", err, ids[0])
		}
		table := e.Table(r.loc, "runs")
		if got := r.count("SELECT COUNT(*) FROM " + table + " WHERE pin = 2"); got != 2 {
			t.Errorf("%d runs are pinned to version 2, want 2", got)
		}
	})
}

// noLog is a log handler that panics at each line.
type noLog struct{ slog.Handler }

func (noLog) Enabled(context.Context, slog.Level) bool  { return true }
func (noLog) Handle(context.Context, slog.Record) error { panic("no disk") }

// TestABrokenLogHandlerStopsNoClaim: a claim names a run that it cannot read in the log, and
// the handler of the app panics. The claim takes the other run.
func TestABrokenLogHandlerStopsNoClaim(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, limited(t, time.Minute), e, nil, sqlstore.WithLogger(slog.New(noLog{slog.DiscardHandler})))
		bad, good := r.create("plan"), r.create("plan")
		q := "UPDATE " + e.Table(r.loc, "runs") + " SET state = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
		if _, err := r.s.DB().ExecContext(r.ctx, q, []byte("not json"), string(bad)); err != nil {
			t.Fatal(err)
		}
		if cs := r.claim(10, "plan"); len(cs) != 1 || cs[0].Row.ID != good {
			t.Errorf("a claim took %d runs, want the one that can be read", len(cs))
		}
	})
}

// TestADamagedWaiterHidesNoOtherKey: the first run that waits for one key cannot be
// read. Waiters still lists the other key with its waiter.
func TestADamagedWaiterHidesNoOtherKey(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newWakeRig(t, e)
		r.holder("other", "plan") // of the key ws
		r.create("other")
		h := r.claim(1, "other")
		if len(h) != 1 || !r.admit(h[0], "second") {
			t.Fatal("the holder of the second key was not admitted")
		}
		bad := r.create("mid")
		if cs := r.claim(1, "mid"); len(cs) != 1 || r.admit(cs[0], "second") {
			t.Fatal("the waiter of the second key was not refused")
		}
		page, err := r.be.Query(r.ctx, backend.RunQuery{Flow: "plan"})
		if err != nil || len(page.Runs) != 1 {
			t.Fatalf("the waiter of ws: %d runs, %v", len(page.Runs), err)
		}
		want := page.Runs[0].ID
		r.spoil(bad) // the keys are listed by hash, and that of "second" is before that of "ws"
		rows, err := r.be.Waiters(r.ctx, "", 10)
		if !slices.ContainsFunc(rows, func(w backend.RunRow) bool { return w.ID == want && w.FullKey == "ws" }) {
			t.Fatalf("Waiters lists %d runs, %v; want the waiter of ws among them", len(rows), err)
		}
	})
}

// TestADamagedChildStopsNoCancelOfItsSiblings: the worker of a cancelled run died, and
// one of the run's children cannot be read. The others are cancelled all the same, in a
// small family and in a large one. The run itself ends once that child can be read.
func TestADamagedChildStopsNoCancelOfItsSiblings(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		for _, n := range []int{3, 250} {
			r := newDeadRig(t, e)
			top := r.running(nil)
			kids := r.spawn(top, "m#0", n, nil)
			r.die(top.Row.ID)
			mend := r.spoiled(slices.Min(kids))
			for range 3 {
				r.other(0)
				r.clk.Advance(2 * time.Minute)
			}
			if got := r.countRuns("status = 'cancelled'"); got != n-1 {
				t.Errorf("%d of %d children are cancelled, want all but the damaged one", got, n)
			}
			if got := r.status(top.Row.ID); got != journal.RunRunning {
				t.Errorf("the dead run is %s beside a child that nobody can read", got)
			}
			mend()
			r.other(0)
			if got := r.countRuns("status = 'cancelled'"); got != n+1 {
				t.Errorf("%d runs are cancelled once the child can be read, want %d", got, n+1)
			}
		}
	})
}

// TestManyDamagedRunsHideNoOther: the worker of a cancelled run died, and 500 of the
// run's children cannot be read, of which 200 have a child of their own. The last child
// can, and it is cancelled with its own child, though a walk looks at 200 such runs. The
// damaged ones fill the first statement, which asks for 500 ids in their order: so the
// last child comes after them on every database.
func TestManyDamagedRunsHideNoOther(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		top := r.running(nil)
		const good = workflow.RunID("r_last") // after every other id, which is of hex digits
		kids := r.spawn(top, "m#0", 501, func(k *backend.NewRun) {
			if k.Parent.Index == 500 {
				k.ID, k.Flow = good, "mid"
			}
		})
		c := r.claim(1, "mid")[0]
		below := r.spawn(c, "m#0", 1, nil)[0]
		r.settle(c, journal.Settlement{Status: journal.RunWaiting})
		for i, id := range kids[:500] {
			r.spoil(id)
			if i >= 200 {
				continue
			}
			q := "UPDATE " + e.Table(r.loc, "runs") + " SET parent = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
			if _, err := r.s.DB().ExecContext(r.ctx, q, string(id), string(r.create("plan"))); err != nil {
				t.Fatal(err)
			}
		}
		r.die(top.Row.ID)
		for i := 0; i < 20 && r.status(good) != journal.RunCancelled; i++ { // a claim ends what its time allows
			r.other(0)
			r.clk.Advance(2 * time.Minute)
		}
		if a, b := r.status(good), r.status(below); a != journal.RunCancelled || b != journal.RunCancelled {
			t.Errorf("the child that can be read is %s and its own %s, want both cancelled", a, b)
		}
		if got := r.status(top.Row.ID); got != journal.RunRunning {
			t.Errorf("the dead run is %s beside children that nobody can read", got)
		}
	})
}

// TestADamagedCallerStopsNoCancelOfOthers: the worker of a cancelled run died, and a run
// that waits for the end of one of its children cannot be read. That child stays, and
// the others are cancelled, in a family that takes more than one part.
func TestADamagedCallerStopsNoCancelOfOthers(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		top := r.running(nil)
		kids := r.spawn(top, "m#0", 250, nil)
		caller := r.create("plan")
		r.askedBy(slices.Min(kids), caller)
		r.spoil(caller)
		r.die(top.Row.ID)
		for range 5 {
			r.other(0)
			r.clk.Advance(2 * time.Minute)
		}
		if got := r.countRuns("status = 'cancelled'"); got != 249 {
			t.Errorf("%d of 250 children are cancelled, want all but the one with a damaged caller", got)
		}
	})
}

// spoiled is spoil with the way back.
func (r *rig) spoiled(id workflow.RunID) (mend func()) {
	r.t.Helper()
	var state []byte
	table := r.e.Table(r.loc, "runs")
	if err := r.s.DB().QueryRowContext(r.ctx, "SELECT state FROM "+table+" WHERE id = "+ph(r.e, 1), string(id)).Scan(&state); err != nil {
		r.t.Fatal(err)
	}
	r.spoil(id)
	return func() {
		r.t.Helper()
		if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+table+" SET state = "+ph(r.e, 1)+" WHERE id = "+ph(r.e, 2), state, string(id)); err != nil {
			r.t.Fatal(err)
		}
	}
}

// TestADamagedHolderHidesNoOther: one of two runs with a slot of a key cannot be read.
// Holders lists the other, and counts both.
func TestADamagedHolderHidesNoOther(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newDeadRig(t, e)
		if err := r.be.SetLimit(r.ctx, "ws", backend.MaxRuns(2)); err != nil {
			t.Fatal(err)
		}
		a, b := r.running(nil), r.running(nil)
		if !r.admit(a, "ws") || !r.admit(b, "ws") {
			t.Fatal("two runs were not admitted under a limit of two")
		}
		r.spoil(a.Row.ID)
		rows, total, err := r.be.Holders(r.ctx, "ws", 10)
		if err != nil || total != 2 || len(rows) != 1 || rows[0].ID != b.Row.ID {
			t.Errorf("Holders answers %d rows of %d, %v; want the good one of 2", len(rows), total, err)
		}
	})
}
