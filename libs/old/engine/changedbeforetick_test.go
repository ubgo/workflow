package engine_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// duringTick is an engine of r that does something while the start of its n-th tick is
// under way, and counts the starts.
func duringTick(r *rig, n int, do func()) (eng *engine.Engine, starts *int) {
	starts = new(int)
	return r.engine(engine.InterceptStart(func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if *starts++; *starts == n {
			do()
		}
		return next(ctx, q)
	})), starts
}

// TestAScheduleChangedBeforeItsTickStartsNothing: schedules a and b are due in one round. While the
// tick of a starts, an operator pauses, deletes or changes b on another engine. The old b
// starts nothing any more.
func TestAScheduleChangedBeforeItsTickStartsNothing(t *testing.T) {
	for name, c := range map[string]struct {
		change func(r *rig, fl workflow.Flow[in, out]) error
		want   int
	}{
		"nothing": {func(*rig, workflow.Flow[in, out]) error { return nil }, 2},
		"paused":  {func(r *rig, _ workflow.Flow[in, out]) error { return r.eng.PauseSchedule(r.ctx, "sch-changed", "b") }, 1},
		"deleted": {func(r *rig, _ workflow.Flow[in, out]) error { return r.eng.DeleteSchedule(r.ctx, "sch-changed", "b") }, 1},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t)
			fl := tickFlow("sch-changed")
			eng, starts := duringTick(r, 1, func() {
				if err := c.change(r, fl); err != nil {
					t.Error(err)
				}
			})
			r.scheduled(eng, fl, workflow.Schedule(fl, "a", everyMinute, in{ID: "a"}), workflow.Schedule(fl, "b", everyMinute, in{ID: "b"}))
			r.idle(eng)
			r.fk.Advance(time.Minute)
			r.idle(eng)
			if n := len(r.runsOf("sch-changed")); n != c.want || *starts != c.want {
				t.Errorf("%d runs of %d starts, want %d", n, *starts, c.want)
			}
		})
	}
}

// TestAChangedScheduleStartsWithItsNewInput: the same, but the operator gives b another
// input. Its tick starts one run, with the new input.
func TestAChangedScheduleStartsWithItsNewInput(t *testing.T) {
	r := newFakeRig(t)
	var ran []string
	fl := workflow.Define("sch-input", func(_ workflow.Ctx, v in) (out, error) { ran = append(ran, v.ID); return out{}, nil })
	eng, _ := duringTick(r, 1, func() {
		if err := r.eng.PutSchedule(r.ctx, workflow.Schedule(fl, "b", everyMinute, in{ID: "new"})); err != nil {
			t.Error(err)
		}
	})
	w := eng.Worker(engine.Slots(1))
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	if err := w.Schedule(workflow.Schedule(fl, "a", everyMinute, in{ID: "a"}), workflow.Schedule(fl, "b", everyMinute, in{ID: "old"})); err != nil {
		t.Fatal(err)
	}
	r.run(w)
	r.idle(eng)
	r.fk.Advance(time.Minute)
	r.idle(eng)
	r.fk.Advance(time.Second) // a look after the round, with the changed row
	r.idle(eng)
	if slices.Sort(ran); !slices.Equal(ran, []string{"a", "new"}) {
		t.Errorf("ran with the inputs %v, want a and new", ran)
	}
}

// TestAPauseEndsTheLateTicks: five late ticks of a FireAll schedule start one after the
// other, and it is paused while the second starts. The other three wait for the end of
// the pause, and no tick has two runs.
func TestAPauseEndsTheLateTicks(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("sch-late")
	eng, starts := duringTick(r, 2, func() {
		if err := r.eng.PauseSchedule(r.ctx, "sch-late", "s"); err != nil {
			t.Error(err)
		}
	})
	r.scheduled(eng, fl, workflow.Schedule(fl, "s", everyMinute, in{ID: "x"}, workflow.Misfire(workflow.FireAll, 0)))
	r.idle(eng)
	r.fk.Advance(5 * time.Minute)
	r.idle(eng)
	if ts := r.ticksOf("sch-late"); len(ts) != 2 || *starts != 2 {
		t.Fatalf("paused at the second tick: %d starts, ticks %v; want two", *starts, ts)
	}
	rows, err := r.eng.Schedules(r.ctx)
	if err != nil || len(rows) != 1 || !rows[0].LastTick.Equal(epoch.Add(2*time.Minute)) || !rows[0].Next.Equal(epoch.Add(3*time.Minute)) {
		t.Errorf("paused: %+v, %v; want the second as its last tick and the third as its next", rows, err)
	}
	if err := r.eng.ResumeSchedule(r.ctx, "sch-late", "s"); err != nil {
		t.Fatal(err)
	}
	r.idle(eng)
	if ts := r.ticksOf("sch-late"); len(ts) != 5 || *starts != 5 {
		t.Errorf("resumed: %d starts, ticks %v; want each of the five once", *starts, ts)
	}
}
