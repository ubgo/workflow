package engine_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// A SkipIfRunning tick fired again after its Advance failed (a crash between
// the tick's Create and Advance) finds its own run in the slot: Advance
// records that run, and the tick starts nothing more.
func TestRefiredSkipTickKeepsItsRun(t *testing.T) {
	r := newFakeRig(t)
	be := &faulty{Backend: r.be, method: "Advance", how: fails}
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Clock(r.fk), engine.GiveBackDelay(time.Millisecond))
	approve := workflow.NewSignal[string]("approve")
	fl := workflow.Define("sch-refire", func(ctx workflow.Ctx, v in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", approve)
		return out{}, err
	}, workflow.Accepts(approve))
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}, workflow.SkipIfRunning()))
	r.idle(r.eng)
	be.armed.Store(true)
	r.advance(time.Minute)
	r.idle(r.eng)
	if !be.hit.Load() {
		t.Fatal("Advance never failed")
	}
	runs := r.runsOf("sch-refire")
	if len(runs) != 1 {
		t.Fatalf("%d runs, want 1", len(runs))
	}
	rows, err := r.eng.Schedules(r.ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("%v, %v", rows, err)
	}
	if rows[0].LastRun != runs[0].ID {
		t.Fatalf("Advance recorded run %q, want the tick's own %q", rows[0].LastRun, runs[0].ID)
	}
}

// Two triggers at one instant of the backend's clock name one tick: the
// second is told the run exists, not handed it as its own.
func TestTriggerTwiceAtOneInstant(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("sch-trig2")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", hourly, in{ID: "x"}))
	r.idle(r.eng)
	first, err := r.eng.TriggerSchedule(r.ctx, "sch-trig2", "beat")
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.eng.TriggerSchedule(r.ctx, "sch-trig2", "beat")
	if !errors.Is(err, workflow.ErrExists) || second.ID != first.ID {
		t.Fatalf("second trigger: %v, %v; want ErrExists with %v", second, err, first.ID)
	}
}
