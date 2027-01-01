package main

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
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
	if n, err := giveUp(ctx, eng, clk.Now().Add(-90*24*time.Hour), "bad"); err != nil || n != 1 {
		t.Fatalf("gave up %d, %v, want 1", n, err)
	}
	for i, want := range []workflow.RunStatus{workflow.StatusCancelled, workflow.StatusFailed} {
		if in, err := runs[i].Info(ctx); err != nil || in.Status != want {
			t.Errorf("run %d is %s, %v, want %s", i, in.Status, err, want)
		}
	}
}

// giveUp leaves a flow that is not named, such as a failed undo, to a person: once cancelled it is never made again, and
// what it had to give back would stay as it is.
func TestGiveUpLeavesAFailedUndo(t *testing.T) {
	ctx, clk := t.Context(), clock.NewFake(monday)
	eng := engine.New(memory.New(memory.WithClock(clk)), engine.Clock(clk), engine.Logger(nil))
	fails := func(workflow.Ctx, int) (int, error) { return 0, errors.New("no") }
	order, giveBack := workflow.Define("order", fails), workflow.Define(undo.FlowName, fails)
	worker := eng.Worker()
	if err := worker.Register(order, giveBack); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	_, err := order.Start(ctx, eng, 1)
	left, err2 := giveBack.Start(ctx, eng, 1)
	if err := errors.Join(err, err2, worker.Idle(ctx), worker.Drain(ctx), <-ended); err != nil {
		t.Fatal(err)
	}
	if n, err := giveUp(ctx, eng, monday.Add(time.Hour), "order"); n != 1 || err != nil {
		t.Fatalf("it gave up %d runs, %v; want the order alone", n, err)
	}
	if in, err := left.Info(ctx); err != nil || in.Status != workflow.StatusFailed {
		t.Fatalf("the undo is %s, %v; want it failed still", in.Status, err)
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
	if n, err := giveUp(ctx, eng, later, "bad"); n != 2 || err != nil {
		t.Fatalf("it gave up %d runs, %v; want 2", n, err)
	}
	gone := errors.New("the database is gone")
	be.first[ids[1]], be.first[ids[2]] = gone, gone
	if n, err := giveUp(ctx, eng, later, "bad"); n != 0 || !errors.Is(err, gone) {
		t.Fatalf("it gave up %d runs, %v; want the error of the database", n, err)
	}
}

// unread is a backend whose lists cannot read one run, as sqlstore answers for a row that
// is damaged or of a newer release.
type unread struct {
	*memory.Backend
	bad workflow.RunID
}

func (b unread) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	page, err := b.Backend.Query(ctx, q)
	n := len(page.Runs)
	page.Runs = slices.DeleteFunc(page.Runs, func(r backend.RunRow) bool { return r.ID == b.bad })
	if err == nil && len(page.Runs) < n {
		err = &backend.DamagedError{Names: []string{string(b.bad)}, Err: errors.New("of a newer release")}
	}
	return page, err
}

// One run that cannot be read stops neither giveUp nor the check, and both name it.
func TestARunThatCannotBeReadStopsNeither(t *testing.T) {
	ctx, clk := t.Context(), clock.NewFake(monday)
	mem := memory.New(memory.WithClock(clk))
	eng := engine.New(mem, engine.Clock(clk), engine.Logger(nil))
	bad := workflow.Define("bad", func(workflow.Ctx, int) (int, error) { return 0, errors.New("no") })
	worker := eng.Worker()
	if err := worker.Register(bad); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	var first workflow.RunID
	for i := range 3 {
		run, err := bad.Start(ctx, eng, i)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = run.Ref().ID
		}
	}
	if err := errors.Join(worker.Idle(ctx), worker.Drain(ctx), <-ended); err != nil {
		t.Fatal(err)
	}
	eng = engine.New(unread{mem, first}, engine.Clock(clk), engine.Logger(nil))
	alerts(t, eng, "2 run(s) failed", "1 run(s) cannot be read: ["+string(first)+"]", "no worker is alive")
	n, err := giveUp(ctx, eng, monday.Add(time.Hour), "bad")
	if damaged := (*backend.DamagedError)(nil); n != 2 || !errors.As(err, &damaged) || !slices.Equal(damaged.Names, []string{string(first)}) {
		t.Fatalf("it gave up %d runs, %v; want the two others and the name of the one", n, err)
	}
}
