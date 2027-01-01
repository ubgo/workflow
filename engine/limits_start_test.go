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
	"github.com/ubgo/workflow/memory"
)

var shopGo = workflow.NewSignal[string]("go")

// shopFlow syncs one shop, holds its place while it waits for a signal, and lets max
// runs of a shop in.
func shopFlow(max int) workflow.Flow[string, string] {
	return workflow.Define("shop-sync", func(ctx workflow.Ctx, shop string) (string, error) {
		return workflow.Wait(ctx, "go", shopGo)
	}, workflow.Accepts(shopGo)).
		LimitBy(max, func(shop string) string { return "sync:" + shop }, workflow.SkipWhenFull())
}

// shopWorker starts a worker of fl, and stop ends it as a deploy does.
func shopWorker(ctx context.Context, t *testing.T, be *memory.Backend, fl workflow.Flow[string, string], opts ...engine.WorkerOption) (eng *engine.Engine, idle, stop func()) {
	t.Helper()
	eng = engine.New(be, engine.Poll(10*time.Millisecond))
	w := eng.Worker(opts...)
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- w.Start(ctx) }()
	idle = func() {
		t.Helper()
		if err := w.Idle(ctx); err != nil {
			t.Fatal(err)
		}
	}
	stop = func() {
		t.Helper()
		if err := w.Drain(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-ended; err != nil {
			t.Fatal(err)
		}
	}
	return eng, idle, stop
}

func shopStatus(ctx context.Context, t *testing.T, h workflow.Handle[string], want workflow.RunStatus) {
	t.Helper()
	i, err := h.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if i.Status != want {
		t.Fatalf("setting: the run is %s, want %s", i.Status, want)
	}
}

// A shop whose plan allows nothing for a while, and then five runs again, gets runs again.
func TestSkipWhenFullStartsAgainAfterMaxOfWasZero(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var plan atomic.Int64
	plan.Store(5)
	fl := shopFlow(5)
	eng, idle, stop := shopWorker(ctx, t, memory.New(), fl,
		engine.MaxOf("sync:", func(context.Context, string) (backend.Limit, error) { return backend.MaxRuns(int(plan.Load())), nil }))
	defer stop()

	first, err := fl.Start(ctx, eng, "acme")
	if err != nil {
		t.Fatal(err)
	}
	idle()
	shopStatus(ctx, t, first, workflow.StatusWaiting)

	plan.Store(0) // the shop did not pay; its run goes on, for it has its place
	if err := workflow.Send(ctx, eng, first.Ref(), shopGo, "go"); err != nil {
		t.Fatal(err)
	}
	idle()
	shopStatus(ctx, t, first, workflow.StatusDone)

	plan.Store(5) // it paid, and nothing of it runs
	for range 3 {
		if _, err := fl.Start(ctx, eng, "acme"); err != nil {
			t.Errorf("MaxOf says 5 and no run has a place: Start says %v, want a run (ErrSkipped: %v)", err, errors.Is(err, workflow.ErrSkipped))
		}
		idle()
	}
}

// A release that raises the maximum from 1 to 5 lets a second run start beside one that
// waits: "Key and max follow the code and the input" (LimitBy).
func TestSkipWhenFullFollowsARaisedLimitBy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	be := memory.New()
	old := shopFlow(1)
	eng, idle, stop := shopWorker(ctx, t, be, old)
	first, err := old.Start(ctx, eng, "acme")
	if err != nil {
		t.Fatal(err)
	}
	idle()
	shopStatus(ctx, t, first, workflow.StatusWaiting)
	if _, err := old.Start(ctx, eng, "acme"); !errors.Is(err, workflow.ErrSkipped) {
		t.Fatalf("setting: a second start under 1: %v, want ErrSkipped", err)
	}
	stop()

	raised := shopFlow(5)
	eng, idle, stop = shopWorker(ctx, t, be, raised)
	defer stop()
	idle()
	if _, err := raised.Start(ctx, eng, "acme"); err != nil {
		t.Errorf("the code allows 5 and one run has a place: Start says %v, want a run", err)
	}
}
