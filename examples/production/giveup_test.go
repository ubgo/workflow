package main

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// giveUp cancels the old failed run and leaves the new one to a person.
func TestGiveUp(t *testing.T) {
	ctx, clk := t.Context(), clock.NewFake(monday)
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk), engine.Logger(nil))
	bad := workflow.Define("bad", func(workflow.Ctx, string) (string, error) { return "", errors.New("no") })
	worker := eng.Worker()
	if err := worker.Register(bad); err != nil {
		t.Fatal(err)
	}
	go func() { _ = worker.Start(ctx) }()
	var runs []workflow.Handle[string]
	for range 2 {
		h, err := bad.Start(ctx, eng, "x")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Result(ctx); err == nil {
			t.Fatal("it did not fail")
		}
		if err := eng.Idle(ctx); err != nil {
			t.Fatal(err)
		}
		runs = append(runs, h)
		clk.Advance(80 * 24 * time.Hour)
	}
	if n, err := giveUp(ctx, eng, clk.Now().Add(-90*24*time.Hour)); err != nil || n != 1 {
		t.Fatalf("gave up %d, %v, want 1", n, err)
	}
	for i, want := range []workflow.RunStatus{workflow.StatusCancelled, workflow.StatusFailed} {
		if in, err := runs[i].Info(ctx); err != nil || in.Status != want {
			t.Errorf("run %d is %s, %v, want %s", i, in.Status, err, want)
		}
	}
}
