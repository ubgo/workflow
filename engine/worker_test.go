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

// plain is a flow with one call that counts its runs.
func plain(name string, n *atomic.Int32) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "one", func(context.Context) (out, error) {
			return out{N: int(n.Add(1))}, nil
		})
	})
}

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
	done := make(chan error, 1)
	go func() { done <- w.Start(r.ctx) }()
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
