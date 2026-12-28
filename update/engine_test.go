package update_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	workflow "github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/update"
)

// engineRig is the real engine on the memory backend, both on one fake clock,
// with a worker for cart and ticket running until the test ends.
func engineRig(t *testing.T) (context.Context, *engine.Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	fk := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
	eng := engine.New(memory.New(memory.WithClock(fk)), engine.Clock(fk), engine.Poll(10*time.Millisecond))
	w := eng.Worker()
	if err := w.Register(cart, ticket); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker: %v", err)
		}
	})
	return ctx, eng
}

// movedEngine is the engine as an Asker whose Deliver returns only once the
// run has left its generation, so Ask meets a run that continued as new (the
// timing the test host's moved gives) without racing the worker.
type movedEngine struct{ *engine.Engine }

func (e movedEngine) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	info, err := e.Engine.Info(ctx, to)
	if err != nil {
		return err
	}
	if err := e.Engine.Deliver(ctx, to, d); err != nil {
		return err
	}
	for {
		now, err := e.Engine.Info(ctx, to)
		if err != nil {
			return err
		}
		if now.Generation > info.Generation {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
}

// TestAskOnTheEngine: on the real engine, a flow that replies and ends gives
// Ask its reply.
func TestAskOnTheEngine(t *testing.T) {
	ctx, eng := engineRig(t)
	h, err := cart.Start(ctx, eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	got, err := update.Ask[int, int](ctx, eng, h.Ref(), add, 4, update.Poll(time.Millisecond))
	if err != nil || got != 4 {
		t.Fatalf("ask: %d %v, want 4", got, err)
	}
	if out, err := h.Result(ctx); err != nil || out != 4 {
		t.Fatalf("the run: %d %v, want 4", out, err)
	}
}

// TestAskOnTheEngineAfterContinueAsNew: on the real engine, a flow that
// replies and then continues as new in the same pass leaves its reply in the
// generation it ended. The engine has no ExportAll yet, so Ask cannot read
// that generation and returns ErrNoReply, the documented fail-safe. Once the
// engine gains ExportAll, this expectation becomes the real reply: 40 here.
func TestAskOnTheEngineAfterContinueAsNew(t *testing.T) {
	ctx, eng := engineRig(t)
	h, err := ticket.Start(ctx, eng, 2)
	if err != nil {
		t.Fatal(err)
	}
	got, err := update.Ask[int, int](ctx, movedEngine{eng}, h.Ref(), add, 4, update.Poll(time.Millisecond))
	if !errors.Is(err, update.ErrNoReply) || !strings.Contains(err.Error(), "continued as new") {
		t.Fatalf("ask: %d %v, want ErrNoReply (40 once the engine has ExportAll)", got, err)
	}
	if ctx.Err() != nil {
		t.Fatal("Ask polled until its ctx ended")
	}
}
