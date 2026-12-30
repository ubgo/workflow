package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// A program whose settings are not set still runs its flows, and a worker of
// Queues("") takes the runs that name no queue and no others.
func TestZeroOptionsStillRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	eng := engine.New(memory.New(), engine.Logger(nil), engine.Lease(0), engine.Poll(0), engine.Grace(0), engine.GiveBackDelay(0))
	worker := eng.Worker(engine.Slots(0), engine.LiveWithin(0), engine.UnservedAfter(0), engine.Queues(""))
	hello := workflow.Define("hello", func(_ workflow.Ctx, who string) (string, error) { return "hello " + who, nil })
	if err := worker.Register(hello); err != nil {
		t.Fatal(err)
	}
	go func() { _ = worker.Start(ctx) }()
	other, err := hello.Start(ctx, eng, "nobody", workflow.Queue("photos"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := hello.Start(ctx, eng, "alice")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := h.Result(ctx); err != nil || out != "hello alice" {
		t.Fatalf("%q, %v", out, err)
	}
	if in, err := other.Info(ctx); err != nil || in.Status != workflow.StatusQueued {
		t.Errorf("the run of another queue is %s, %v", in.Status, err)
	}
}
