package sentry_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sentry"
)

// notice is one notice of run r at generation 1, attempt 1, as the memory
// engine tells a resumed run: Resume keeps its instance, generation and
// attempt.
func notice(r string, s workflow.RunStatus, left journal.PassLeft) workflow.Observed {
	o := workflow.Observed{Run: workflow.RunID(r), Flow: "f", Instance: "i1", Generation: 1, Attempt: 1, Status: s, Left: left}
	if s == workflow.StatusFailed || s == workflow.StatusChanged {
		o.Err = errors.New("x")
	}
	return o
}

// TestResumedFailSentAgain: a run that fails, is resumed and fails again at
// the same instance, generation and attempt is two events, one per stop, as
// doc.go says: nothing is remembered across notices.
func TestResumedFailSentAgain(t *testing.T) {
	rep, tr := started(t)
	obs := rep.Observer()
	for _, o := range []workflow.Observed{
		notice("r", journal.RunCreated, ""),
		notice("r", workflow.StatusRunning, ""),
		notice("r", workflow.StatusFailed, journal.PassSettled),
		notice("r", workflow.StatusQueued, ""),
		notice("r", workflow.StatusRunning, ""),
		notice("r", workflow.StatusFailed, journal.PassSettled),
	} {
		obs(o)
	}
	if got := len(flushed(t, rep, tr)); got != 2 {
		t.Fatalf("events %d, want 2: the resumed run failed twice", got)
	}
}

// TestEngineResumedFailTwice: on the memory engine under a fake clock, a run
// that fails, is resumed with engine.Resume and fails again is two events.
func TestEngineResumedFailTwice(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var failed atomic.Int32
	failing := workflow.Define("resumed", func(ctx workflow.Ctx, in card) (string, error) {
		return workflow.Run(ctx, "send", func(context.Context) (string, error) {
			return "", errors.New("smtp down")
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 1}))
	})
	fk := clock.NewFake(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC))
	rep, tr := started(t)
	eng := engine.New(memory.New(memory.WithClock(fk)), engine.Clock(fk), engine.Poll(10*time.Millisecond),
		engine.Observe(func(o workflow.Observed) {
			rep.Observer()(o) // before the count the test waits for
			if o.Status == workflow.StatusFailed && o.Left == journal.PassSettled {
				failed.Add(1)
			}
		}))
	w := eng.Worker()
	if err := w.Register(failing); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	idle := func() { // all that is due has run, and its notices are told
		t.Helper()
		if err := w.Idle(ctx); err != nil {
			t.Fatal(err)
		}
	}
	h, err := failing.Start(ctx, eng, card{Number: secret})
	if err != nil {
		t.Fatal(err)
	}
	idle()
	if n := failed.Load(); n != 1 {
		t.Fatalf("the run failed %d times, want 1", n)
	}
	if err := eng.Resume(ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	idle()
	if n := failed.Load(); n != 2 {
		t.Fatalf("the resumed run failed %d times in all, want 2", n)
	}
	ev := flushed(t, rep, tr)
	if len(ev) != 2 {
		t.Fatalf("events %d, want 2: the run failed, was resumed and failed again", len(ev))
	}
	for _, e := range ev {
		if e.Tags[sentry.TagStatus] != "failed" {
			t.Errorf("status tag %q", e.Tags[sentry.TagStatus])
		}
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}
