package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func (f *faulty) Now(ctx context.Context) (time.Time, error) {
	if err := f.fault(ctx, "Now"); err != nil {
		return time.Time{}, err
	}
	return f.Backend.Now(ctx)
}

func (f *faulty) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	if err := f.fault(ctx, "Snapshot"); err != nil {
		return journal.Snapshot{}, err
	}
	return f.Backend.Snapshot(ctx, run)
}

func (f *faulty) Put(ctx context.Context, run journal.RunID, l journal.Lease, recs ...journal.Record) error {
	if err := f.fault(ctx, "Put"); err != nil {
		return err
	}
	return f.Backend.Put(ctx, run, l, recs...)
}

func (f *faulty) Create(ctx context.Context, nr ...backend.NewRun) ([]backend.Created, error) {
	if err := f.fault(ctx, "Create"); err != nil {
		return nil, err
	}
	return f.Backend.Create(ctx, nr...)
}

func (f *faulty) FireDue(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
	if err := f.fault(ctx, "FireDue"); err != nil {
		return nil, err
	}
	return f.Backend.FireDue(ctx, n)
}

func (f *faulty) Advance(ctx context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (bool, error) {
	if err := f.fault(ctx, "Advance"); err != nil {
		return false, err
	}
	return f.Backend.Advance(ctx, flow, name, prev, next, tick, run)
}

// The schedule calls of the loop follow the same rule: a FireDue, Advance,
// tick Create or Now that fails, panics or hangs once fires every tick once,
// and the loop goes on.
func TestSchedulerMisbehaves(t *testing.T) {
	for _, method := range []string{"FireDue", "Advance", "Create", "Now"} {
		for _, how := range []misbehaviour{fails, panics, hangs} {
			t.Run(method+"/"+how.String(), func(t *testing.T) {
				t.Parallel()
				scheduleMisbehaves(t, method, how)
			})
		}
	}
}

func scheduleMisbehaves(t *testing.T, method string, how misbehaviour) {
	r := newFakeRig(t)
	be := &faulty{Backend: r.be, method: method, how: how}
	r.eng = engine.New(be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Clock(r.fk), engine.Lease(1500*time.Millisecond), engine.GiveBackDelay(time.Millisecond))
	fl := tickFlow("sch-guard")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	be.armed.Store(true)
	for range 5 {
		r.advance(time.Minute)
	}
	r.idle(r.eng)
	ticks := map[time.Time]bool{}
	for _, run := range r.runsOf("sch-guard") {
		if ticks[run.Tick] {
			t.Fatalf("tick %v started twice", run.Tick)
		}
		ticks[run.Tick] = true
	}
	if len(ticks) != 5 {
		t.Fatalf("%d ticks fired of 5", len(ticks))
	}
	if !be.hit.Load() {
		t.Fatalf("%s was never called", method)
	}
}
