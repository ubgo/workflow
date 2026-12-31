package main

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// onFailedRun is a writer that calls do when repair says for the first time that a run
// failed: after it planned the reset of that run, and before it resets it.
type onFailedRun struct {
	strings.Builder
	do func(key string)
}

func (w *onFailedRun) Write(p []byte) (int, error) {
	key, _, failed := strings.Cut(string(p), " failed at ")
	if do := w.do; failed && do != nil {
		w.do = nil
		do(key)
	}
	return w.Builder.Write(p)
}

// Repair goes on when somebody else resets the run it is at, and resets or cancels runs
// behind that one: the last run gets its repair.
func TestRepairGoesOnAfterARunSomebodyTouched(t *testing.T) {
	ctx := t.Context()
	eng := engine.New(memory.New(), engine.Logger(nil))
	down := errors.New("the mail server is down")
	broken := &service{name: "mail.send", fails: []error{down, down, down, down}}
	send := workflow.Define("send", func(ctx workflow.Ctx, to string) (string, error) {
		return workflow.Do(ctx, "mail", broken, to)
	})
	worker := eng.Worker(engine.Slots(1))
	if err := worker.Register(send); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	refs := map[string]workflow.RunRef{}
	for _, key := range []string{"a", "b", "c", "d"} {
		run, err := send.Start(ctx, eng, key, workflow.Key(key))
		if err != nil {
			t.Fatal(err)
		}
		refs[key] = run.Ref()
	}
	// The worker stops, so a run that was reset stays queued.
	if err := errors.Join(worker.Idle(ctx), worker.Drain(ctx), <-ended); err != nil {
		t.Fatal(err)
	}

	left := []string{"a", "b", "c", "d"}
	next := func() string {
		key := left[0]
		left = left[1:]
		return key
	}
	w := &onFailedRun{}
	w.do = func(key string) {
		left = slices.DeleteFunc(left, func(k string) bool { return k == key })
		start := journal.ResetRequest{From: journal.FromStart}
		if err := errors.Join(eng.Reset(ctx, refs[key], start), eng.Reset(ctx, refs[next()], start), eng.Cancel(ctx, refs[next()])); err != nil {
			t.Error(err)
		}
	}
	if err := repair(ctx, w, eng); err != nil {
		t.Fatalf("%v, after\n%s", err, w)
	}
	if n := strings.Count(w.String(), " is left alone: "); n != 3 {
		t.Errorf("%d runs were left alone, want 3:\n%s", n, w)
	}
	if !strings.HasSuffix(w.String(), "\n3 of 4 failed runs are left alone\n") {
		t.Errorf("the end does not say how many runs were left alone:\n%s", w)
	}
	if n := strings.Count(w.String(), " failed at "); n != 2 {
		t.Errorf("%d resets were planned, want that of the first run and of the last:\n%s", n, w)
	}
	last := left[0]
	if row, err := eng.Get(ctx, refs[last]); err != nil || row.Status != workflow.StatusQueued || row.Attempt != 2 {
		t.Errorf("the last run is %+v, %v; want it queued for attempt 2", row, err)
	}
}
