package engine_test

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// An option of a schedule or of a key, and another one, while one of the two changes.

// deployScheduled is deploy with a schedule.
func (r *rig) deployScheduled(fl workflow.Definition, s workflow.ScheduleDef) (stop func()) {
	r.t.Helper()
	r.eng = r.engine()
	w := r.worker0(r.eng, fl)
	if err := w.Schedule(s); err != nil {
		r.t.Fatal(err)
	}
	stop = sync.OnceFunc(r.stoppable(w))
	r.t.Cleanup(stop)
	return stop
}

// runs fails the test when the flow has another number of runs.
func (r *rig) runs(when, flow string, want int) {
	r.t.Helper()
	if n := r.childCount(flow); n != want {
		r.t.Fatalf("%s: %d runs, want %d", when, n, want)
	}
}

// A release gives a schedule SkipIfRunning while the run of a tick goes on. That run came
// without it and does not count, so the next tick starts one beside it. From then on ticks are
// skipped until that second run is over.
func TestSkipIfRunningAddedWhileARunGoesOn(t *testing.T) {
	r := newFakeRig(t)
	const flow = "pair-skip"
	fl := workflow.Define(flow, func(ctx workflow.Ctx, _ in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", opsOK)
		return out{}, err
	}, workflow.Accepts(opsOK))
	stop := r.deployScheduled(fl, workflow.Schedule(fl, "hourly", hourly, in{ID: "a"}))
	r.idle(r.eng)
	r.advance(time.Hour)
	first := r.only(flow)
	stop()

	r.deployScheduled(fl, workflow.Schedule(fl, "hourly", hourly, in{ID: "a"}, workflow.SkipIfRunning(), workflow.Revision(1)))
	r.idle(r.eng)
	r.advance(time.Hour)
	r.runs("the first tick with SkipIfRunning", flow, 2)
	r.advance(time.Hour)
	r.runs("the tick after it", flow, 2)
	r.ok(first)
	r.idle(r.eng)
	r.advance(time.Hour)
	r.runs("the run from before is over, and the other goes on", flow, 2)
	for _, run := range r.runsOf(flow) {
		if run.ID != first.ID {
			r.ok(workflow.RunRef{ID: run.ID})
		}
	}
	r.idle(r.eng)
	r.advance(time.Hour)
	r.runs("nothing goes on", flow, 3)
}

// The misfire policy changes while a schedule is paused and misses ticks. When the schedule
// goes on, the policy of that moment decides of all of them.
func TestTheMisfirePolicyOfTheMomentDecides(t *testing.T) {
	every, newest := workflow.Misfire(workflow.FireAll, 0), workflow.Misfire(workflow.FireOnce, 0)
	for what, c := range map[string]struct {
		was, is workflow.ScheduleOption
		want    int
	}{"from the newest to all": {newest, every, 3}, "from all to the newest": {every, newest, 1}} {
		for _, byOperator := range []bool{false, true} {
			t.Run(what+map[bool]string{false: ", by a release", true: ", by an operator"}[byOperator], func(t *testing.T) {
				r := newFakeRig(t)
				fl := tickFlow("pair-misfire")
				stop := r.deployScheduled(fl, workflow.Schedule(fl, "hourly", hourly, in{ID: "a"}, c.was))
				r.idle(r.eng)
				if err := r.eng.PauseSchedule(r.ctx, "pair-misfire", "hourly"); err != nil {
					t.Fatal(err)
				}
				r.advance(3*time.Hour + 30*time.Minute)
				changed := workflow.Schedule(fl, "hourly", hourly, in{ID: "a"}, c.is, workflow.Revision(1))
				if byOperator {
					if err := r.eng.PutSchedule(r.ctx, changed); err != nil {
						t.Fatal(err)
					}
				} else {
					stop()
					r.deployScheduled(fl, changed)
				}
				r.idle(r.eng)
				r.runs("still paused", "pair-misfire", 0)
				if err := r.eng.ResumeSchedule(r.ctx, "pair-misfire", "hourly"); err != nil {
					t.Fatal(err)
				}
				r.advance(time.Second)
				r.runs("it goes on", "pair-misfire", c.want)
			})
		}
	}
}

// Two programs on one database have another KeptKeys, and both prune. The shorter one counts
// for the keys of both.
func TestTheShorterKeptKeysCounts(t *testing.T) {
	r := newFakeRig(t, engine.KeptKeys(365*24*time.Hour))
	other := r.engine(engine.KeptKeys(time.Hour))
	fl := tickFlow("pair-kept")
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"}, workflow.Key("k"), workflow.KeepKey())
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.is("its run", h.Ref(), journal.RunDone)
	r.advance(2 * time.Hour)
	names := func(eng *engine.Engine) bool {
		t.Helper()
		if _, err := eng.Prune(r.ctx, r.fk.Now(), 10); err != nil {
			t.Fatal(err)
		}
		_, err := eng.Get(r.ctx, fl.Key("k"))
		return err == nil
	}
	if !names(r.eng) {
		t.Error("two hours after the end a prune with a KeptKeys of a year forgot the key")
	}
	if names(other) {
		t.Error("a prune with a KeptKeys of an hour kept the key")
	}
}

// A trigger of a schedule with SkipIfRunning starts nothing while the run of a tick goes on,
// and its own run counts for the ticks. A pause of the schedule stops neither it nor that.
func TestATriggerObeysSkipIfRunning(t *testing.T) {
	r := newFakeRig(t)
	const flow = "pair-trigger"
	fl := workflow.Define(flow, func(ctx workflow.Ctx, _ in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", opsOK)
		return out{}, err
	}, workflow.Accepts(opsOK))
	r.deployScheduled(fl, workflow.Schedule(fl, "hourly", hourly, in{ID: "a"}, workflow.SkipIfRunning()))
	r.idle(r.eng)
	r.advance(time.Hour)
	tick := r.only(flow)
	r.advance(time.Minute) // a trigger in the second of the tick finds its run
	if _, err := r.eng.TriggerSchedule(r.ctx, flow, "hourly"); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("a trigger beside the run of a tick: %v, want ErrSkipped", err)
	}
	r.ok(tick)
	r.idle(r.eng)
	if err := r.eng.PauseSchedule(r.ctx, flow, "hourly"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.eng.TriggerSchedule(r.ctx, flow, "hourly"); err != nil {
		t.Fatalf("a trigger of a paused schedule with no run: %v", err)
	}
	if err := r.eng.ResumeSchedule(r.ctx, flow, "hourly"); err != nil {
		t.Fatal(err)
	}
	r.advance(time.Hour)
	r.runs("the next tick, beside the run of the trigger", flow, 2)
}
