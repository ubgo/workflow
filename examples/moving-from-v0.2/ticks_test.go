package main

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// snippet:missed
// missed returns the ticks of a schedule that nobody fired between the closing
// of the old program and the first tick of the new one. fired are the ticks
// that the old program did, from the app's own table.
func missed(row engine.ScheduleRow, closed time.Time, fired func(time.Time) bool) ([]time.Time, error) {
	s, err := cron.Parse(row.Def.Spec.Expr)
	if err != nil {
		return nil, err
	}
	loc := row.Def.Spec.Loc
	if loc == nil {
		loc = time.UTC
	}
	var ticks []time.Time
	for _, tick := range s.Between(closed.Add(-time.Hour), row.Next, loc, 10_000) { // an hour earlier: one may have been lost before
		if tick.Before(row.Next) && !fired(tick) {
			ticks = append(ticks, tick)
		}
	}
	return ticks, nil
}

// snippet:end

// The old program closed at 20:10 and had fired the tick of 20:00. The new
// schedule is put at 21:20, before its worker starts. Every quarter of an hour
// is done once: by the old program, by hand, or by the new schedule.
func TestMissedTicks(t *testing.T) {
	ctx := context.Background()
	at := func(hour, minute int) time.Time { return time.Date(2027, 3, 1, hour, minute, 0, 0, time.UTC) }
	clk := clock.NewFake(at(21, 20))
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk), engine.Log(nil))
	var done []string
	report := workflow.Define("report", func(ctx workflow.Ctx, tick time.Time) (string, error) {
		if tick.IsZero() {
			tick = workflow.Info(ctx).Tick
		}
		return workflow.Run(ctx, "write", func(context.Context) (string, error) {
			done = append(done, tick.UTC().Format("15:04"))
			return "", nil
		})
	})
	worker := eng.Worker(engine.Slots(1))
	if err := worker.Register(report); err != nil {
		t.Fatal(err)
	}
	quarters := workflow.Schedule(report, "quarters", cron.Spec{Expr: "*/15 * * * *"}, time.Time{})
	if err := eng.PutSchedule(ctx, quarters); err != nil {
		t.Fatal(err)
	}
	rows, err := eng.Schedules(ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("%d schedules, %v", len(rows), err)
	}
	old := []time.Time{at(19, 15), at(19, 30), at(19, 45), at(20, 0)}
	ticks, err := missed(rows[0], at(20, 10), func(tick time.Time) bool { return slices.ContainsFunc(old, tick.Equal) })
	if err != nil {
		t.Fatal(err)
	}
	for _, tick := range ticks {
		if _, err := report.Start(ctx, eng, tick, workflow.Key("tick/"+tick.Format(time.RFC3339))); err != nil {
			t.Fatal(err)
		}
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(ctx) }()
	if err := eng.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	clk.Advance(11 * time.Minute) // 21:31: the new schedule's own first tick
	if err := eng.Idle(ctx); err != nil {
		t.Fatal(err)
	}
	if err := worker.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	slices.Sort(done)
	if got, want := fmt.Sprint(done), "[20:15 20:30 20:45 21:00 21:15 21:30]"; got != want {
		t.Errorf("the new program did %s, want %s", got, want)
	}
}
