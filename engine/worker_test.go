package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// An observer that panics while a run is held gives the run back; the worker
// lives on and runs it on the next claim.
func TestObserverPanicGivesBack(t *testing.T) {
	var panics atomic.Int32
	obs := func(o journal.Observed) {
		if o.Status == journal.RunRunning && panics.Add(1) == 1 {
			panic("observer broke")
		}
	}
	r := newRig(t, engine.Observe(obs), engine.GiveBackDelay(20*time.Millisecond))
	var n atomic.Int32
	fl := plain("obs", &n)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := h.Result(r.ctx)
	if err != nil || got.N != 1 {
		t.Fatalf("result %+v, %v; want N=1", got, err)
	}
	if panics.Load() < 2 {
		t.Fatalf("observer saw %d running notices, want a second claim", panics.Load())
	}
	if !strings.Contains(r.log.String(), "observer panicked") {
		t.Fatalf("log has no panic line:\n%s", r.log.String())
	}
	h2, err := fl.Start(r.ctx, r.eng, in{ID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h2.Result(r.ctx); err != nil || got.N != 2 {
		t.Fatalf("second run %+v, %v", got, err)
	}
}

// Register and Schedule take all they are given or nothing, so a program that
// leaves out the bad one may call them again with the rest.
func TestARefusedCallRegistersNothing(t *testing.T) {
	r := newFakeRig(t)
	good, other, ref := tickFlow("all-good"), tickFlow("all-other"), workflow.Ref[in, out]("all-ref")
	w := r.eng.Worker()
	for name, bad := range map[string][]workflow.Definition{"a Ref": {good, ref}, "the same flow twice": {good, good}} {
		if err := w.Register(bad...); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("%s: %v, want ErrMisuse", name, err)
		}
		if r.eng.Serves("all-good", 1) {
			t.Errorf("%s: the refused call registered the flow in front of it", name)
		}
	}
	if err := w.Register(good, other); err != nil {
		t.Errorf("the corrected call: %v", err)
	}
	s, late := workflow.Schedule(good, "a", everyMinute, in{}), workflow.Schedule(good, "b", everyMinute, in{})
	if err := w.Schedule(s, late, late); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a schedule given twice: %v, want ErrMisuse", err)
	}
	if err := w.Schedule(s, late); err != nil {
		t.Errorf("the corrected call: %v", err)
	}
}

// A start-only engine starts runs but refuses to run a worker.
func TestStartOnly(t *testing.T) {
	r := newRig(t, engine.StartOnly())
	var n atomic.Int32
	fl := plain("so", &n)
	w := r.eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(r.ctx); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("Start = %v, want ErrMisuse", err)
	}
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if s := r.status(h.Ref()); s != journal.RunQueued {
		t.Fatalf("status %v, want queued", s)
	}
	r.worker(r.engine(), defs(fl))
	if got, err := h.Result(r.ctx); err != nil || got.N != 1 {
		t.Fatalf("result %+v, %v", got, err)
	}
}

// Drain of a worker that does not run returns at once: before Start, after a Start that
// was refused, and again after the end. A Start that comes after it ends by itself, and
// leaves the runs to other workers.
func TestDrainOfAWorkerThatDoesNotRun(t *testing.T) {
	r := newRig(t)
	drain := func(when string, w *engine.Worker) {
		t.Helper()
		got := make(chan error, 1)
		go func() { got <- w.Drain(r.ctx) }()
		if err := recv(t, got, "Drain "+when); err != nil {
			t.Errorf("Drain %s: %v", when, err)
		}
	}
	fl := workflow.Define("nd", func(_ workflow.Ctx, v in) (out, error) { return out{N: 1}, nil })
	w := r.eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	drain("before Start", w)
	drain("before Start, again", w)
	if err := stopped(t, begin(r.ctx, w)); err != nil {
		t.Errorf("Start after Drain: %v, want nil", err)
	}
	if s := r.status(h.Ref()); s != journal.RunQueued {
		t.Errorf("the run is %s after a worker that was drained before its start", s)
	}
	drain("after the end", w)
	over, cancel := context.WithCancel(r.ctx)
	cancel()
	if err := w.Drain(over); !errors.Is(err, context.Canceled) {
		t.Errorf("Drain with a ctx that has ended: %v, want its error", err)
	}

	refused := r.engine(engine.StartOnly()).Worker()
	if err := refused.Start(r.ctx); !errors.Is(err, workflow.ErrMisuse) {
		t.Fatalf("Start on a start-only engine: %v", err)
	}
	drain("after a refused Start", refused)
}

// Two workers of one engine may have the same flow, each for its own queue.
func TestTwoWorkersOfOneEngineRunTheSameFlow(t *testing.T) {
	r := newRig(t)
	fl := workflow.Define("tw", func(_ workflow.Ctx, v in) (out, error) { return out{N: len(v.ID)}, nil })
	r.worker(r.eng, defs(fl), engine.Queues(""))
	r.worker(r.eng, defs(fl), engine.Queues("bank"))
	for _, q := range []string{"", "bank"} {
		h, err := fl.Start(r.ctx, r.eng, in{ID: "abc"}, workflow.Queue(q))
		if err != nil {
			t.Fatal(err)
		}
		if got, err := h.Result(r.ctx); err != nil || got.N != 3 {
			t.Errorf("in queue %q: %v, %v", q, got, err)
		}
	}
}

// Drain lets the running pass finish while claiming nothing new, then
// Start returns nil.
func TestDrain(t *testing.T) {
	r, b := newLooksRig(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var n atomic.Int32
	fl := workflow.Define("drain", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "slow", func(context.Context) (out, error) {
			if n.Add(1) == 1 {
				close(entered)
				hold(t, release)
			}
			return out{N: 1}, nil
		})
	})
	w := r.eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	done := begin(r.ctx, w)
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	recv(t, entered, "the step")
	drained := make(chan error, 1)
	go func() { drained <- w.Drain(r.ctx) }()
	r.eventually("the drain to stop claims", func() bool { return b.full.Load() > 0 })
	h2, err := fl.Start(r.ctx, r.eng, in{ID: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if !b.more(r.ctx, 5, "n") {
		t.Fatal("the worker looks no more while it drains")
	}
	select {
	case err := <-drained:
		t.Fatalf("Drain returned %v while a pass ran", err)
	default:
	}
	close(release)
	if err := recv(t, drained, "Drain"); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	if err := stopped(t, done); err != nil {
		t.Fatalf("Start after Drain: %v", err)
	}
	if s := r.status(h.Ref()); s != journal.RunDone {
		t.Fatalf("drained run %v, want done", s)
	}
	if s := r.status(h2.Ref()); s != journal.RunQueued {
		t.Fatalf("run after Drain %v, want queued", s)
	}
}
