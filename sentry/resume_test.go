package sentry_test

import (
	"context"
	"errors"
	"fmt"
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
// the same instance, generation and attempt is two events, one per stop.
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

// TestResumedChangedSentAgain: with WithChanged, changed, a resume, then
// changed again is two events.
func TestResumedChangedSentAgain(t *testing.T) {
	rep, tr := started(t, sentry.WithChanged())
	obs := rep.Observer()
	for _, o := range []workflow.Observed{
		notice("r", workflow.StatusRunning, ""),
		notice("r", workflow.StatusChanged, journal.PassSettled),
		notice("r", workflow.StatusQueued, ""),
		notice("r", workflow.StatusRunning, ""),
		notice("r", workflow.StatusChanged, journal.PassSettled),
	} {
		obs(o)
	}
	if got := len(flushed(t, rep, tr)); got != 2 {
		t.Fatalf("events %d, want 2: the resumed run stopped changed twice", got)
	}
}

// TestDuplicateSettleStillOnce: a settle told twice with no queued or
// running notice between is one event, a notice of another run between
// changes nothing, the engine's double cancelled notice sends nothing, and
// a pass end that is not settled is never a failure, even after a resume.
func TestDuplicateSettleStillOnce(t *testing.T) {
	rep, tr := started(t, sentry.WithChanged())
	obs := rep.Observer()
	for _, o := range []workflow.Observed{
		notice("r", workflow.StatusRunning, ""),
		notice("r", workflow.StatusFailed, journal.PassSettled),
		notice("other", workflow.StatusRunning, ""),
		notice("other", workflow.StatusQueued, ""),
		notice("r", workflow.StatusFailed, journal.PassSettled),
		notice("r", workflow.StatusWaiting, ""),
		notice("r", workflow.StatusFailed, journal.PassSettled),
		notice("r", workflow.StatusCancelled, ""),
		notice("r", workflow.StatusCancelled, ""),
		notice("r", workflow.StatusQueued, ""),
		notice("r", workflow.StatusFailed, journal.PassGaveBack),
		notice("r", workflow.StatusFailed, journal.PassSettleFailed),
	} {
		obs(o)
	}
	if got := len(flushed(t, rep, tr)); got != 1 {
		t.Fatalf("events %d, want 1", got)
	}
}

// TestEndIndexBounded: the per-run index of remembered ends never outgrows
// the ring, and a run forgotten by eviction or by a resume leaves nothing
// behind; an evicted end that comes back is sent, a remembered one is not.
func TestEndIndexBounded(t *testing.T) {
	rep, tr := started(t, sentry.WithQueue(20000))
	obs := rep.Observer()
	for i := range 3 * sentry.MaxEnds {
		obs(notice(fmt.Sprint("r", i%(sentry.MaxEnds+7)), workflow.StatusFailed, journal.PassSettled))
		if i%5 == 0 {
			obs(notice(fmt.Sprint("r", i%(sentry.MaxEnds+7)), workflow.StatusQueued, ""))
		}
	}
	ends, runs := sentry.EndsSize(rep)
	if ends > sentry.MaxEnds || runs > ends {
		t.Fatalf("remembered %d ends of %d runs, want at most %d of at most as many runs", ends, runs, sentry.MaxEnds)
	}
	for i := range sentry.MaxEnds + 7 {
		obs(notice(fmt.Sprint("r", i), workflow.StatusQueued, ""))
	}
	if ends, runs := sentry.EndsSize(rep); ends != 0 || runs != 0 {
		t.Fatalf("after every run was queued again: %d ends of %d runs remembered, want none", ends, runs)
	}
	_ = flushed(t, rep, tr)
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
			if o.Status == workflow.StatusFailed && o.Left == journal.PassSettled {
				failed.Add(1)
			}
			rep.Observer()(o)
		}))
	w := eng.Worker()
	if err := w.Register(failing); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	ticking, stopTicking := context.WithCancel(ctx)
	defer stopTicking()
	go func() {
		for ticking.Err() == nil {
			fk.Advance(100 * time.Millisecond)
			time.Sleep(5 * time.Millisecond)
		}
	}()
	h, err := failing.Start(ctx, eng, card{Number: secret})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return failed.Load() == 1 })
	if err := eng.Resume(ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return failed.Load() == 2 })
	stopTicking()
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
