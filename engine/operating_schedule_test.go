package engine_test

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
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
