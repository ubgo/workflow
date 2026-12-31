package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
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

// raced is a backend on which others end or delete runs, or which breaks, just before a cancel.
type raced struct {
	*memory.Backend
	first map[workflow.RunID]error // the answer to the cancel of a run
}

func (b raced) Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	if err := b.first[id]; err != nil {
		return nil, err
	}
	return b.Backend.Cancel(ctx, id)
}

// giveUp goes on when a run ended or was deleted since it read it, and counts only the
// runs it cancelled. Any other error stops it.
func TestGiveUpGoesOnAfterARunSomebodyTouched(t *testing.T) {
	ctx, clk := t.Context(), clock.NewFake(monday)
	be := raced{memory.New(memory.WithClock(clk)), map[workflow.RunID]error{}}
	eng := engine.New(be, engine.Clock(clk), engine.Logger(nil))
	bad := workflow.Define("bad", func(workflow.Ctx, int) (int, error) { return 0, errors.New("no") })
	worker := eng.Worker()
	if err := worker.Register(bad); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	var ids []workflow.RunID
	for i := range 4 {
		run, err := bad.Start(ctx, eng, i)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, run.Ref().ID)
	}
	if err := errors.Join(worker.Idle(ctx), worker.Drain(ctx), <-ended); err != nil {
		t.Fatal(err)
	}
	later := monday.Add(time.Hour)
	be.first[ids[1]], be.first[ids[2]] = workflow.ErrRunEnded, workflow.ErrNotFound
	if n, err := giveUp(ctx, eng, later); n != 2 || err != nil {
		t.Fatalf("it gave up %d runs, %v; want 2", n, err)
	}
	gone := errors.New("the database is gone")
	be.first[ids[1]], be.first[ids[2]] = gone, gone
	if n, err := giveUp(ctx, eng, later); n != 0 || !errors.Is(err, gone) {
		t.Fatalf("it gave up %d runs, %v; want the error of the database", n, err)
	}
}
