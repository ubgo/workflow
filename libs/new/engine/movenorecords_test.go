package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// MoveMatching with NoRecords moves only runs that fit every version. A run whose first
// pass is under way has saved nothing yet, and stays: moved, that pass would save the
// calls of version 1 on a run of version 2, whose body makes others.
func TestMoveNoRecordsLeavesARunningPassAlone(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	began, release := make(chan struct{}, 1), make(chan struct{})
	one := func(context.Context) (int, error) { return 1, nil }
	v1 := workflow.Define("move-running", func(ctx workflow.Ctx, _ int) (int, error) {
		select {
		case began <- struct{}{}:
		default:
		}
		<-release // the pass has not made its first call yet
		if _, err := workflow.Run(ctx, "a", one); err != nil {
			return 0, err
		}
		if err := workflow.Sleep(ctx, "nap", 20*time.Millisecond); err != nil {
			return 0, err
		}
		return 1, nil
	})
	v2 := workflow.Define("move-running", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "b", one)
	}, workflow.Version(2))

	eng := engine.New(memory.New(), engine.Poll(5*time.Millisecond), engine.Logger(nil))
	w := eng.Worker(engine.Slots(1))
	if err := w.Register(v1, v2); err != nil {
		t.Fatal(err)
	}
	ran := make(chan error, 1)
	wctx, stop := context.WithCancel(ctx)
	go func() { ran <- w.Start(wctx) }()
	defer func() { stop(); <-ran }()

	h, err := v1.Start(ctx, eng, 1)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-began:
	case <-ctx.Done():
		close(release)
		t.Fatal("the pass of version 1 never began")
	}
	row, err := eng.Get(ctx, h.Ref())
	if err != nil || row.Status != journal.RunRunning || row.Records != 0 || row.Pin != 1 {
		close(release)
		t.Fatalf("setting: the run is %s with %d records on version %d, %v; want running, 0, 1", row.Status, row.Records, row.Pin, err)
	}
	moved, err := eng.MoveMatching(ctx, backend.MoveFilter{Flow: "move-running", Pin: 1, NoRecords: true}, 2, 10)
	close(release)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := h.Result(ctx); err != nil || out != 1 || moved != 0 {
		t.Errorf("moved %d runs, and the run gave %d, %v; want 0 runs, and the 1 of version 1", moved, out, err)
	}
}
