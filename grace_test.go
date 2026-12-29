package workflow_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// A branch that computes for longer than the grace, while the body waits to
// make a new call, stops a run whose code did not change (design 4.8). The
// error names that cause and what to do, and with a longer grace the run goes
// on and nothing runs twice.
func TestALongComputationIsNamed(t *testing.T) {
	st, ran := journal.NewMemoryJournal(), map[string]int{}
	piece := func(id string) func(context.Context) (string, error) {
		return func(context.Context) (string, error) { ran[id]++; return id, nil }
	}
	paid := workflow.NewSignal[string]("paid")
	compute := time.Duration(0)
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			if _, err := workflow.Run(ctx, "a1", piece("a1")); err != nil {
				return "", err
			}
			time.Sleep(compute) // stands for plain Go that computes
			return workflow.Run(ctx, "a2", piece("a2"))
		})
		if compute == 0 { // the first time, both calls are saved before the wait
			if _, err := b.Get(ctx); err != nil {
				return "", err
			}
		}
		if _, err := workflow.Wait(ctx, "w", paid); err != nil {
			return "", err
		}
		return workflow.Run(ctx, "new", piece("new"))
	}, workflow.Accepts(paid))
	run := func(grace time.Duration, answer func(context.Context, workflow.Waiting) ([]byte, error)) (string, error) {
		return workflow.RunInline(bg, fl, "x", workflow.Store(st), workflow.RunIDOf("r"), workflow.Grace(grace), workflow.Answers(answer))
	}
	if _, err := run(time.Second, func(context.Context, workflow.Waiting) ([]byte, error) { return nil, workflow.ErrWaiting }); !errors.Is(err, workflow.ErrWaiting) {
		t.Fatal(err)
	}
	compute = 300 * time.Millisecond
	yes := func(context.Context, workflow.Waiting) ([]byte, error) { return []byte(`"y"`), nil }
	_, err := run(30*time.Millisecond, yes)
	if !errors.Is(err, workflow.ErrChanged) || !strings.Contains(err.Error(), "a2#0 was not reached") || !strings.Contains(err.Error(), "raise the grace and run it again, and for later runs put the long computation inside a Run, in a new version") {
		t.Fatalf("%v", err)
	}
	if out, err := run(10*time.Second, yes); out != "new" || err != nil || ran["a1"] != 1 || ran["a2"] != 1 || ran["new"] != 1 {
		t.Fatalf("%q %v, ran %v", out, err, ran)
	}
}
