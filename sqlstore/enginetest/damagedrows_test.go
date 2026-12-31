package enginetest_test

import (
	"bytes"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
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
		var damaged *backend.DamagedSchedulesError
		if !errors.As(err, &damaged) || !slices.Equal(damaged.Names, []string{"f/a-newer", "f/b-nowhere"}) || !errors.Is(err, cron.ErrZone) {
			t.Errorf("the list answers %v, want the names of both", err)
		}
		if got := schedNames(rows); !slices.Equal(got, []string{"c", "d"}) {
			t.Errorf("the list has %v, want the good ones", got)
		}
		if err := r.be.SetSchedulePaused(r.ctx, "f", "a-newer", true); err != nil {
			t.Error(err)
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
