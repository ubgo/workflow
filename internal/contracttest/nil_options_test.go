package contracttest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/workflowtest"
)

// An app that has no observer, no clock or no table of its own may give RunInline the
// nil it has, as it may give it to an engine: it is the option not given.
func TestANilOfAnOptionOfRunInlineIsTheOptionNotGiven(t *testing.T) {
	clk := clock.NewFake(startOf2026)
	seen := 0
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) { return 7, workflow.Sleep(ctx, "nap", time.Hour) })
	got, err := workflow.RunInline(bg, fl, 0, nil, workflow.Clock(clk), workflow.Clock(nil), workflow.Observe(nil), workflow.Observe(func(workflow.Observed) { seen++ }),
		workflow.Answers(nil), workflow.WithErrors(nil), workflow.Hook(workflow.Hooks{}))
	if err != nil || got != 7 || seen == 0 || !clk.Now().Equal(startOf2026.Add(time.Hour)) {
		t.Errorf("%d, %v, %d notices, the clock at %v", got, err, seen, clk.Now())
	}
}

// A run with no store that looks kept would park and be gone.
func TestAStoreThatIsNilIsRefused(t *testing.T) {
	ran := false
	fl := workflow.Define("f", func(workflow.Ctx, int) (int, error) { ran = true; return 0, nil })
	var none journal.InlineStore
	if _, err := workflow.RunInline(bg, fl, 0, workflow.Store(none)); !errors.Is(err, workflow.ErrMisuse) || ran {
		t.Errorf("%v, ran %v; want ErrMisuse and false", err, ran)
	}
}

func TestASignalThatIsNilIsRefused(t *testing.T) {
	fl := workflow.Define("f", func(workflow.Ctx, int) (int, error) { return 0, nil }, workflow.Accepts(nil))
	if !errors.Is(fl.Err(), workflow.ErrMisuse) {
		t.Errorf("%v, want ErrMisuse", fl.Err())
	}
}

// Each call that takes options passes over a nil one.
func TestANilOptionIsSkipped(t *testing.T) {
	yes := workflow.NewSignal[string]("yes")
	child := workflow.Define("child", func(_ workflow.Ctx, in int) (int, error) { return in, nil }, nil).LimitBy(5, func(int) string { return "k" }, nil)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		if err := workflow.Event(ctx, "e", "m", nil); err != nil {
			return 0, err
		}
		if _, err := workflow.Run(ctx, "r", func(context.Context) (int, error) { return 1, nil }, nil); err != nil {
			return 0, err
		}
		if _, err := workflow.Do(ctx, "d", echoAct[int]("echo"), 1, nil); err != nil {
			return 0, err
		}
		if _, err := workflow.Wait(ctx, "w", yes, nil); err != nil {
			return 0, err
		}
		g, err := workflow.Spawn(ctx, "s", child, []int{1}, nil)
		if err != nil {
			return 0, err
		}
		if _, err := workflow.Wait(ctx, "done", g.Done(), nil); err != nil {
			return 0, err
		}
		return workflow.Call(ctx, "c", child, 2, nil)
	}, nil, workflow.Accepts(yes))
	if got, err := workflowtest.Check(t, fl, 0, nil, workflowtest.Answers(yes, "go")); err != nil || got != 2 {
		t.Errorf("Check: %d, %v", got, err)
	}
	if ds := workflowtest.Replay(bg, []workflow.Definition{fl}, nil, nil); len(ds) != 0 {
		t.Errorf("Replay: %v", ds)
	}
	if d := workflow.Schedule(fl, "nightly", cron.Spec{Expr: "0 2 * * *"}, 0, nil); d.Err() != nil {
		t.Errorf("Schedule: %v", d.Err())
	}
	eng := engine.New(memory.New())
	h, err := fl.Start(bg, eng, 0, nil, workflow.WithSignal(yes, "go", nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := workflow.Send(bg, eng, h.Ref(), yes, "again", nil); err != nil {
		t.Errorf("Send: %v", err)
	}
}
