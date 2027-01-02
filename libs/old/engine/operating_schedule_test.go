package engine_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// ticksOf are the ticks that made a run of the flow, in order.
func (r *rig) ticksOf(flow string) (ts []time.Time) {
	r.t.Helper()
	for _, run := range r.runsOf(flow) {
		ts = append(ts, run.Tick.UTC())
	}
	slices.SortFunc(ts, time.Time.Compare)
	return ts
}

// A run that failed does not stop a schedule with SkipIfRunning: the next tick
// starts its run. The failed one can still be resumed after a repair, and the
// ticks go on as before.
func TestAFailedNightDoesNotStopTheSchedule(t *testing.T) {
	r := newFakeRig(t)
	var broken atomic.Bool
	broken.Store(true)
	var asked atomic.Int32
	fl := workflow.Define("ops-night", func(ctx workflow.Ctx, _ in) (out, error) {
		o, err := workflow.Run(ctx, "ask", func(context.Context) (out, error) { return out{N: int(asked.Add(1))}, nil })
		if err == nil && broken.Load() {
			return out{}, workflow.Permanent(errors.New("a bug in the body"))
		}
		return o, err
	})
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "hourly", hourly, in{ID: "x"}, workflow.SkipIfRunning()))
	r.idle(r.eng)
	r.advance(time.Hour)
	failed := r.only("ops-night")
	r.is("the first tick", failed, journal.RunFailed)

	broken.Store(false)
	r.advance(time.Hour)
	if ts := r.ticksOf("ops-night"); !slices.EqualFunc(ts, []time.Time{epoch.Add(time.Hour), epoch.Add(2 * time.Hour)}, time.Time.Equal) {
		t.Fatalf("the ticks %v ran, want one at ten and one at eleven", ts)
	}
	r.is("a tick later", failed, journal.RunFailed)

	if err := r.eng.Resume(r.ctx, failed); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.advance(time.Hour)
	runs := r.runsOf("ops-night")
	if len(runs) != 3 || asked.Load() != 3 {
		t.Errorf("%d runs asked %d times, want 3 and 3", len(runs), asked.Load())
	}
	for _, run := range runs {
		if run.Status != journal.RunDone {
			t.Errorf("the run of %s is %s, want done", run.Tick, run.Status)
		}
	}
}

// A schedule deleted while no worker runs, as after a restore from a backup, comes
// back with the worker that declares it. Its first tick is the next one: none of
// those that passed meanwhile runs, though the misfire policy asks for them all.
func TestADeletedScheduleComesBackWithItsNextTick(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("ops-deleted")
	start := func() (stop func()) {
		w := r.worker0(r.eng, fl)
		if err := w.Schedule(workflow.Schedule(fl, "hourly", hourly, in{ID: "x"}, workflow.Misfire(workflow.FireAll, 0))); err != nil {
			t.Fatal(err)
		}
		return r.stoppable(w)
	}
	stop := start()
	r.idle(r.eng)
	stop()
	r.fk.Advance(5*time.Hour + 30*time.Minute)
	if err := r.eng.DeleteSchedule(r.ctx, "ops-deleted", "hourly"); err != nil {
		t.Fatal(err)
	}

	r.eng = r.engine()
	defer start()()
	r.idle(r.eng)
	if ts := r.ticksOf("ops-deleted"); len(ts) != 0 {
		t.Fatalf("the ticks %v ran, want none of those that passed", ts)
	}
	r.advance(30 * time.Minute)
	if ts := r.ticksOf("ops-deleted"); !slices.EqualFunc(ts, []time.Time{epoch.Add(6 * time.Hour)}, time.Time.Equal) {
		t.Errorf("the ticks %v ran, want the next one", ts)
	}
}

// replacedAfterRead runs put one time, after a worker read a due schedule and
// before it moves the schedule's next time.
type replacedAfterRead struct {
	*Backend
	once sync.Once
	put  func()
}

func (b *replacedAfterRead) FireDue(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
	rows, err := b.Backend.FireDue(ctx, n)
	if err == nil && len(rows) > 0 {
		b.once.Do(b.put)
	}
	return rows, err
}

// A schedule that is due is changed after a worker read it, before its tick starts or
// while it starts. The tick has one run either way. From then on the schedule ticks as it
// was changed, and does not first wait for the next time of what it was before.
func TestAScheduleReplacedDuringItsTickTicksAsChanged(t *testing.T) {
	t.Run("before the start", func(t *testing.T) {
		replacedDuringItsTick(t, func(r *rig, put func()) *engine.Engine {
			return r.engineOn(&replacedAfterRead{Backend: r.be, put: put})
		})
	})
	t.Run("during the start", func(t *testing.T) {
		replacedDuringItsTick(t, func(r *rig, put func()) *engine.Engine {
			eng, _ := duringTick(r, 1, put)
			return eng
		})
	})
}

// replacedDuringItsTick plays it on the engine that calls put at the moment of the case.
func replacedDuringItsTick(t *testing.T, engineThat func(r *rig, put func()) *engine.Engine) {
	r := newFakeRig(t) // it is 9:00
	fl := tickFlow("sch-replaced")
	replaced := false
	eng := engineThat(r, func() {
		replaced = true
		if err := r.eng.PutSchedule(r.ctx, workflow.Schedule(fl, "s", cron.Spec{Expr: "*/5 * * * *"}, in{})); err != nil {
			t.Error(err)
		}
	})
	r.scheduled(eng, fl, workflow.Schedule(fl, "s", cron.Spec{Expr: "0 0 1 4 *"}, in{})) // 1 April: a month from now
	april := time.Date(2027, 4, 1, 0, 0, 0, 0, time.UTC)
	r.idle(eng) // the schedule is saved
	r.fk.Advance(april.Sub(r.fk.Now()))
	r.idle(eng)
	if !replaced {
		t.Fatal("no worker read the due schedule: the case shows nothing")
	}
	rows, err := r.eng.Schedules(r.ctx)
	if err != nil || len(rows) != 1 || rows[0].Def.Spec.Expr != "*/5 * * * *" {
		t.Fatalf("the schedule is %+v, %v; want the changed one", rows, err)
	}
	r.fk.Advance(time.Second) // the next look, at the changed row
	r.idle(eng)
	if n := len(r.runsOf("sch-replaced")); n != 1 {
		t.Fatalf("%d runs at the first tick, want 1", n)
	}
	r.fk.Advance(5 * time.Minute)
	r.idle(eng)
	for _, run := range r.runsOf("sch-replaced") {
		if run.Tick.Equal(april.Add(5 * time.Minute)) {
			return
		}
	}
	rows, _ = r.eng.Schedules(r.ctx)
	t.Fatalf("no tick 5 minutes after the change to every 5 minutes; the next is at %v", rows[0].Next)
}
