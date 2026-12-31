package libtest_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	workflow "github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/update"
)

// add, cart and ticket are the update package's own test flows, copied here
// so these tests run the same flows on the engine.
var add = workflow.NewSignal[update.Request[int]]("add")

// cart answers n adds with the running total, then checks out.
var cart = workflow.Define("cart", func(ctx workflow.Ctx, n int) (int, error) {
	total := 0
	for i := range n {
		req, err := workflow.Wait(ctx, "add-"+string(rune('a'+i)), add)
		if err != nil {
			return 0, err
		}
		if total, err = update.Reply(ctx, req, func(_ context.Context, q int) (int, error) { return total + q, nil }); err != nil {
			return 0, err
		}
	}
	return total, nil
}, workflow.Accepts(add))

// ticket answers one add per generation, then continues as new.
var ticket workflow.Flow[int, int]

func init() {
	ticket = workflow.Define("ticket", func(ctx workflow.Ctx, n int) (int, error) {
		req, err := workflow.Wait(ctx, "add", add)
		if err != nil {
			return 0, err
		}
		if _, err := update.Reply(ctx, req, func(_ context.Context, q int) (int, error) { return q * 10, nil }); err != nil {
			return 0, err
		}
		if n > 1 {
			return 0, ticket.ContinueAsNew(ctx, n-1)
		}
		return n, nil
	}, workflow.Accepts(add))
}

// engineRig is the real engine on the memory backend, both on one fake clock,
// with a worker for cart and ticket running until the test ends. moved gets one
// for each generation a run left.
func engineRig(t *testing.T) (ctx context.Context, eng *engine.Engine, moved <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	fk := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
	next := make(chan struct{}, 9)
	eng = engine.New(memory.New(memory.WithClock(fk)), engine.Clock(fk), engine.Poll(10*time.Millisecond), engine.Observe(func(o journal.Observed) {
		if o.Status == journal.RunContinued {
			next <- struct{}{}
		}
	}))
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
	return ctx, eng, next
}

// movedEngine is the engine as an Asker whose Deliver returns only once the
// run has left its generation, so Ask meets a run that continued as new (the
// timing the test host's moved gives) without racing the worker.
type movedEngine struct {
	history.Host
	moved <-chan struct{} // the run continued as new
}

func (e movedEngine) Deliver(ctx context.Context, to workflow.RunRef, d workflow.Delivery) error {
	if err := e.Host.Deliver(ctx, to, d); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-e.moved:
		return nil
	}
}

// TestAskOnTheEngine: on the real engine, a flow that replies and ends gives
// Ask its reply.
func TestAskOnTheEngine(t *testing.T) {
	ctx, eng, _ := engineRig(t)
	h, err := cart.Start(ctx, eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	got, err := update.Ask[int, int](ctx, history.Of(eng), h.Ref(), add, 4, update.Poll(time.Millisecond))
	if err != nil || got != 4 {
		t.Fatalf("ask: %d %v, want 4", got, err)
	}
	if out, err := h.Result(ctx); err != nil || out != 4 {
		t.Fatalf("the run: %d %v, want 4", out, err)
	}
}

// TestAskOnTheEngineAfterContinueAsNew: on the real engine, a flow that
// replies and then continues as new in the same pass leaves its reply in the
// generation it ended, and Ask reads it there through history.All.
func TestAskOnTheEngineAfterContinueAsNew(t *testing.T) {
	ctx, eng, moved := engineRig(t)
	h, err := ticket.Start(ctx, eng, 2)
	if err != nil {
		t.Fatal(err)
	}
	got, err := update.Ask[int, int](ctx, movedEngine{history.Of(eng), moved}, h.Ref(), add, 4, update.Poll(time.Millisecond))
	if err != nil || got != 40 {
		t.Fatalf("ask: %d %v, want 40", got, err)
	}
	// Only the ended generation holds a reply: the run waits in its next one.
	now, err := history.Read(ctx, eng.Backend(), h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if now.Generation != 2 || slices.ContainsFunc(now.Records, func(r journal.Record) bool { return r.Kind == journal.KindRun }) {
		t.Fatalf("the run is in generation %d with records %+v, want generation 2 and no reply", now.Generation, now.Records)
	}
}
