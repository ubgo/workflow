package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A schedule tick of a flow with a default queue goes to that queue, where
// a worker serving only that queue claims it (design 4.2, 6.2).
func TestScheduleTickTakesDefaultQueue(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("def-tick", workflow.Queue("emails"))
	w := r.eng.Worker(engine.Queues("emails"))
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	if err := w.Schedule(workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"})); err != nil {
		t.Fatal(err)
	}
	r.run(w)
	r.idle(r.eng)
	r.advance(time.Minute)
	r.advance(time.Second)
	runs := r.runsOf("def-tick")
	if len(runs) != 1 {
		t.Fatalf("%d runs for one tick", len(runs))
	}
	if runs[0].Queue != "emails" || runs[0].Status != journal.RunDone {
		t.Fatalf("tick run on queue %q is %s, want queue emails, done", runs[0].Queue, runs[0].Status)
	}
}

// A Ref start takes the flow's default queue from the flow row; a queue
// named at the start wins.
func TestRefStartTakesDefaultQueue(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("def-ref", workflow.Queue("emails"))
	r.worker(r.eng, defs(fl), engine.Queues("emails"))
	r.idle(r.eng) // the first claim writes the flow row
	ref := workflow.Ref[in, out]("def-ref")
	h, err := ref.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if row, err := r.eng.Get(r.ctx, h.Ref()); err != nil || row.Queue != "emails" || row.Status != journal.RunDone {
		t.Fatalf("ref run: queue %q, %s, %v; want queue emails, done", row.Queue, row.Status, err)
	}
	h2, err := ref.Start(r.ctx, r.eng, in{ID: "b"}, workflow.Queue("other"))
	if err != nil {
		t.Fatal(err)
	}
	if row, err := r.eng.Get(r.ctx, h2.Ref()); err != nil || row.Queue != "other" {
		t.Fatalf("ref run with its own queue: %q, %v", row.Queue, err)
	}
}

// A Ref start of a flow with SkipWhenFull is refused, naming the flow, and
// so is one of a flow no worker has served yet (design 4.2).
func TestRefStartRefusals(t *testing.T) {
	r := newFakeRig(t)
	if _, err := workflow.Ref[in, out]("def-none").Start(r.ctx, r.eng, in{ID: "a"}); !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("ref start of an unserved flow: %v, want ErrUnsupported", err)
	}
	fl := tickFlow("def-skip").LimitBy(1, func(in) string { return "def-skip:k" }, workflow.SkipWhenFull())
	r.worker(r.eng, defs(fl))
	r.idle(r.eng)
	_, err := workflow.Ref[in, out]("def-skip").Start(r.ctx, r.eng, in{ID: "a"})
	if !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("ref start of a SkipWhenFull flow: %v, want ErrUnsupported", err)
	}
	if runs := r.runsOf("def-skip"); len(runs) != 0 {
		t.Fatalf("a refused start made %d runs", len(runs))
	}
}

// A run refused while MaxOf answers MaxRuns(0) is admitted once the app raises
// the cap, with no SetLimit and no slot given back (design 6.8).
func TestMaxOfRaisedAdmitsWithoutSetLimit(t *testing.T) {
	r := newFakeRig(t)
	var open atomic.Bool
	answer := func(context.Context, string) (backend.Limit, error) {
		if open.Load() {
			return backend.MaxRuns(1), nil
		}
		return backend.MaxRuns(0), nil
	}
	fl := tickFlow("def-maxof").LimitBy(5, func(in) string { return "plan:a" })
	r.worker(r.eng, defs(fl), engine.MaxOf("plan:", answer))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	if s := r.status(h.Ref()); s != journal.RunQueued {
		t.Fatalf("under MaxRuns(0) the run is %s, want queued", s)
	}
	open.Store(true)
	for range 4 {
		r.advance(15 * time.Second)
	}
	if s := r.status(h.Ref()); s != journal.RunDone {
		t.Fatalf("after MaxOf raised the cap the run is %s, want done", s)
	}
}
