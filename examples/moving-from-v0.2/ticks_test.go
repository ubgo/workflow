package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

const maxTicks = 10_000

// snippet:missed
// takeSchedule puts a schedule into the new tables and starts the ticks that
// nobody fired since the closing of the old program. fired are those that
// anybody did, the new program too, from the app's own table. Until the first
// new worker is up it can be called again.
func takeSchedule(ctx context.Context, eng *engine.Engine, report workflow.Flow[time.Time, string], def workflow.ScheduleDef, closed time.Time, fired func(time.Time) bool) error {
	// PutSchedule keeps the next tick of a schedule that is there, from a call
	// before or from a move that was called off. So delete it first.
	if err := eng.DeleteSchedule(ctx, def.Flow, def.Name); err != nil && !errors.Is(err, workflow.ErrNotFound) {
		return err
	}
	if err := eng.PutSchedule(ctx, def); err != nil {
		return err
	}
	rows, err := eng.Schedules(ctx)
	if err != nil {
		return err
	}
	for _, row := range rows {
		if row.Def.Flow != def.Flow || row.Def.Name != def.Name {
			continue
		}
		ticks, err := missed(row, closed, fired)
		if err != nil {
			return err
		}
		for _, tick := range ticks {
			key := "tick/" + def.Name + "/" + tick.UTC().Format(time.RFC3339)
			_, err := report.Start(ctx, eng, tick, workflow.Key(key))
			if errors.Is(err, workflow.ErrExists) && !errors.Is(err, workflow.ErrKeyConflict) {
				continue // a call before this one has started it
			}
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// missed returns the ticks before the first one of the new schedule that
// nobody fired. It looks from an hour before the closing: one may have been
// lost then.
func missed(row engine.ScheduleRow, closed time.Time, fired func(time.Time) bool) ([]time.Time, error) {
	s, err := cron.Parse(row.Def.Spec.Expr)
	if err != nil {
		return nil, err
	}
	loc := row.Def.Spec.Loc
	if loc == nil {
		loc = time.UTC
	}
	all := s.Between(closed.Add(-time.Hour), row.Next, loc, maxTicks)
	if len(all) == maxTicks {
		return nil, fmt.Errorf("schedule %s: more than %d ticks since the closing", row.Def.Name, maxTicks)
	}
	return slices.DeleteFunc(all, func(tick time.Time) bool { return !tick.Before(row.Next) || fired(tick) }), nil
}

// snippet:end

// snippet:leave
// leaveSchedule undoes takeSchedule when the move is called off before a new
// worker was up: the old program fires the schedule and makes up its ticks.
func leaveSchedule(ctx context.Context, eng *engine.Engine, def workflow.ScheduleDef) error {
	if err := eng.DeleteSchedule(ctx, def.Flow, def.Name); err != nil && !errors.Is(err, workflow.ErrNotFound) {
		return err
	}
	_, err := eng.CancelMatching(ctx, engine.RunQuery{Flow: def.Flow, Statuses: []workflow.RunStatus{workflow.StatusQueued}})
	return err
}

// snippet:end

// evening is a new program whose worker is not up yet.
type evening struct {
	t      *testing.T
	clk    *clock.Fake
	eng    *engine.Engine
	report workflow.Flow[time.Time, string]
	def    workflow.ScheduleDef
	done   []string
}

func newEvening(t *testing.T, at time.Time, opts ...workflow.ScheduleOption) *evening {
	clk := clock.NewFake(at)
	e := &evening{t: t, clk: clk, eng: engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk), engine.Log(nil))}
	e.report = workflow.Define("report", func(ctx workflow.Ctx, tick time.Time) (string, error) {
		if tick.IsZero() {
			tick = workflow.Info(ctx).Tick
		}
		return workflow.Run(ctx, "write", func(context.Context) (string, error) {
			e.done = append(e.done, tick.UTC().Format("2 15:04"))
			return "", nil
		})
	})
	e.def = workflow.Schedule(e.report, "quarters", cron.Spec{Expr: "*/15 * * * *"}, time.Time{}, opts...)
	return e
}

// quarter is a time on a day in March.
func quarter(day, hour, minute int) time.Time {
	return time.Date(2027, 3, day, hour, minute, 0, 0, time.UTC)
}

// take closes at ten past eight. The old program did every tick before that but
// the ones in lost.
func (e *evening) take(day int, lost ...time.Time) {
	e.t.Helper()
	closed := quarter(day, 20, 10)
	fired := func(tick time.Time) bool { return tick.Before(closed) && !slices.ContainsFunc(lost, tick.Equal) }
	if err := takeSchedule(context.Background(), e.eng, e.report, e.def, closed, fired); err != nil {
		e.t.Fatal(err)
	}
}

// work starts the worker, lets it reach the schedule's own next tick, and
// checks what was done.
func (e *evening) work(until time.Time, want string) {
	e.t.Helper()
	ctx := context.Background()
	worker := e.eng.Worker(engine.Slots(1))
	if err := errors.Join(worker.Register(e.report), worker.Schedule(e.def)); err != nil {
		e.t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()
	err := e.eng.Idle(ctx)
	e.clk.Advance(until.Sub(e.clk.Now()))
	if err := errors.Join(err, e.eng.Idle(ctx), worker.Drain(ctx), <-ended); err != nil {
		e.t.Fatal(err)
	}
	slices.Sort(e.done)
	if got := strings.Join(e.done, ", "); got != want {
		e.t.Errorf("the new program did\n%s, want\n%s", got, want)
	}
}

// The old program closed at 20:10, and the tick of 19:30 was lost before. The
// evening is broken off at 21:20, after the schedule was taken, and goes on at
// 21:50. Every tick is done once.
func TestTakeScheduleAgain(t *testing.T) {
	e := newEvening(t, quarter(1, 21, 20))
	e.take(1, quarter(1, 19, 30))
	e.clk.Advance(30 * time.Minute)
	e.take(1, quarter(1, 19, 30))
	e.work(quarter(1, 22, 1), "1 19:30, 1 20:15, 1 20:30, 1 20:45, 1 21:00, 1 21:15, 1 21:30, 1 21:45, 1 22:00")
}

// The move is called off after the schedule was taken, and done a day later.
// The old program did all ticks between, so the new one does none of them,
// also when its schedule makes up every tick.
func TestTakeScheduleAfterCallingOff(t *testing.T) {
	e := newEvening(t, quarter(1, 21, 20), workflow.Misfire(workflow.FireAll, 0))
	e.take(1)
	if err := leaveSchedule(context.Background(), e.eng, e.def); err != nil {
		t.Fatal(err)
	}
	e.clk.Advance(24 * time.Hour)
	e.take(2)
	e.work(quarter(2, 21, 31), "2 20:15, 2 20:30, 2 20:45, 2 21:00, 2 21:15, 2 21:30")
}

// A limit that is reached is an error, not a shorter list.
func TestTooManyMissedTicks(t *testing.T) {
	row := engine.ScheduleRow{Next: quarter(1, 23, 0), Def: workflow.ScheduleDef{Name: "s", Spec: cron.Spec{Expr: "@every 1s"}}}
	if ticks, err := missed(row, quarter(1, 20, 0), func(time.Time) bool { return false }); err == nil {
		t.Errorf("%d ticks and no error", len(ticks))
	}
}
