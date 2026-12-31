package engine_test

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// On a backend with schedules and no limits, the runs of a schedule run like any
// other, also the one of TriggerSchedule. A schedule with SkipIfRunning is a limit,
// so there it makes no run at all.
func TestSchedulesRunWithoutLimits(t *testing.T) {
	r := newFakeRig(t)
	r.eng = r.engineOn(&hooked{Backend: r.be, has: func(c backend.Capability) bool { return c != backend.CapLimits && r.be.Has(c) }})
	var n, skips atomic.Int32
	fl, skipping := plain("beat", &n), plain("one-at-a-time", &skips)
	w := r.eng.Worker()
	if err := errors.Join(w.Register(fl, skipping), w.Schedule(workflow.Schedule(fl, "hourly", hourly, in{ID: "x"}))); err != nil {
		t.Fatal(err)
	}
	if err := r.eng.PutSchedule(r.ctx, workflow.Schedule(skipping, "hourly", hourly, in{ID: "x"}, workflow.SkipIfRunning())); err != nil {
		t.Fatal(err)
	}
	r.run(w)
	r.idle(r.eng)
	r.advance(time.Hour)
	if n.Load() != 1 {
		t.Fatalf("the tick ran %d times, want once\n%s", n.Load(), r.log.String())
	}
	r.advance(time.Minute) // a trigger at the time of the tick would be the tick
	ref, err := r.eng.TriggerSchedule(r.ctx, "beat", "hourly")
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if s := r.status(ref); s != journal.RunDone || n.Load() != 2 {
		t.Fatalf("the triggered run is %s and %d ran, want done and 2", s, n.Load())
	}
	if _, err := r.eng.TriggerSchedule(r.ctx, "one-at-a-time", "hourly"); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("a trigger with SkipIfRunning: %v, want ErrUnsupported", err)
	}
	if got := len(r.runsOf("one-at-a-time")); got != 0 || skips.Load() != 0 {
		t.Errorf("a schedule with SkipIfRunning made %d runs, want none", got)
	}
}
