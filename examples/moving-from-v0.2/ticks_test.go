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
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

const maxTicks = 10_000

// snippet:missed
// takeSchedule puts a schedule into the new tables and starts the ticks after
// since that nobody fired. input makes a run's input from its tick, the same one
// at each call. fired says what anybody did, the new program too, from the
// app's own table. Until the first new worker is up it can be called again.
func takeSchedule[In, Out any](ctx context.Context, eng *engine.Engine, flow workflow.Flow[In, Out], def workflow.ScheduleDef, input func(tick time.Time) In, since time.Time, fired func(time.Time) bool) error {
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
		ticks, err := missed(row, since, fired)
		if err != nil {
			return err
		}
		for _, tick := range ticks {
			key := "tick/" + def.Name + "/" + tick.UTC().Format(time.RFC3339)
			_, err := flow.Start(ctx, eng, input(tick), workflow.Key(key))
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

// missed returns the ticks after since and before the first one of the new
// schedule that nobody fired.
func missed(row backend.ScheduleRow, since time.Time, fired func(time.Time) bool) ([]time.Time, error) {
	if since.IsZero() || !since.Before(row.Next) {
		return nil, fmt.Errorf("schedule %s: no ticks can be missed since %v", row.Def.Name, since)
	}
	s, err := cron.Parse(row.Def.Spec.Expr)
	if err != nil {
		return nil, err
	}
	loc := row.Def.Spec.Loc
	if loc == nil {
		loc = time.UTC
	}
	all := s.Between(since, row.Next, loc, maxTicks)
	if len(all) == maxTicks {
		return nil, fmt.Errorf("schedule %s: more than %d ticks were missed", row.Def.Name, maxTicks)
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
	_, err := eng.CancelMatching(ctx, backend.RunQuery{Flow: def.Flow, Statuses: []workflow.RunStatus{workflow.StatusQueued}})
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
	e := &evening{t: t, clk: clk, eng: engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk), engine.Logger(nil))}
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

// take closes at ten past eight, and looks at the ticks from an hour before.
// The old program did every tick before the closing but the ones in lost.
func (e *evening) take(day int, lost ...time.Time) {
	e.t.Helper()
	e.takeSince(day, quarter(day, 19, 10), lost...)
}

func (e *evening) takeSince(day int, since time.Time, lost ...time.Time) {
	e.t.Helper()
	closed := quarter(day, 20, 10)
	fired := func(tick time.Time) bool { return tick.Before(closed) && !slices.ContainsFunc(lost, tick.Equal) }
	if err := takeSchedule(context.Background(), e.eng, e.report, e.def, func(tick time.Time) time.Time { return tick }, since, fired); err != nil {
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

// The schedule was made at 19:50, less than an hour before the closing. The
// table of ticks has none from before, and none of those is made up.
func TestTakeScheduleThatIsYoung(t *testing.T) {
	e := newEvening(t, quarter(1, 20, 40))
	e.takeSince(1, quarter(1, 19, 50), quarter(1, 19, 15), quarter(1, 19, 30), quarter(1, 19, 45), quarter(1, 20, 0))
	e.work(quarter(1, 20, 46), "1 20:00, 1 20:15, 1 20:30, 1 20:45")
}

// Two schedules of one flow, one of them in a zone where the full hour is half
// past here. It was looked at from 19:30 on, which is itself a tick and does
// not count. The other schedule's ticks are not touched.
func TestTakeScheduleBesideAnother(t *testing.T) {
	ctx := context.Background()
	e := newEvening(t, quarter(1, 21, 20))
	india, err := time.LoadLocation("Asia/Kolkata")
	if err != nil {
		t.Fatal(err)
	}
	hours := workflow.Schedule(e.report, "hours", cron.Spec{Expr: "0 * * * *", Loc: india}, time.Time{})
	if err := e.eng.PutSchedule(ctx, e.def); err != nil {
		t.Fatal(err)
	}
	none := func(time.Time) bool { return false }
	if err := takeSchedule(ctx, e.eng, e.report, hours, func(tick time.Time) time.Time { return tick }, quarter(1, 19, 30), none); err != nil {
		t.Fatal(err)
	}
	// Another input for a tick that was started is an error, not "started".
	later := func(tick time.Time) time.Time { return tick.Add(time.Second) }
	if err := takeSchedule(ctx, e.eng, e.report, hours, later, quarter(1, 19, 30), none); !errors.Is(err, workflow.ErrKeyConflict) {
		t.Errorf("another input: %v, want ErrKeyConflict", err)
	}
	e.work(quarter(1, 21, 21), "1 20:30")
}

// A since that cannot be right is an error, not an empty list.
func TestSinceMustBeRight(t *testing.T) {
	row := backend.ScheduleRow{Next: quarter(1, 21, 0), Def: workflow.ScheduleDef{Name: "s", Spec: cron.Spec{Expr: "0 0 1 1 *"}}}
	for _, since := range []time.Time{{}, quarter(1, 21, 0), quarter(2, 20, 0)} {
		if _, err := missed(row, since, func(time.Time) bool { return false }); err == nil {
			t.Errorf("since %v: no error", since)
		}
	}
}

// A limit that is reached is an error, not a shorter list.
func TestTooManyMissedTicks(t *testing.T) {
	row := backend.ScheduleRow{Next: quarter(1, 23, 0), Def: workflow.ScheduleDef{Name: "s", Spec: cron.Spec{Expr: "@every 1s"}}}
	if ticks, err := missed(row, quarter(1, 20, 0), func(time.Time) bool { return false }); err == nil {
		t.Errorf("%d ticks and no error", len(ticks))
	}
}
