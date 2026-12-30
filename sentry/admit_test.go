package sentry_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sentry"
)

// TestAdmissionFailResumedElsewhere: a run that fails at admission, is
// resumed by an operator's engine this Reporter does not watch, and fails at
// admission again is two events. The two engines share one memory backend.
func TestAdmissionFailResumedElsewhere(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var bad atomic.Bool
	var waiting, failed atomic.Int32
	admit := workflow.Define("admit", func(ctx workflow.Ctx, in card) (string, error) {
		if _, err := workflow.Run(ctx, "first", func(context.Context) (string, error) { return "ok", nil }); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "nap", time.Second); err != nil {
			return "", err
		}
		return "done", nil
	}).LimitBy(1, func(card) string {
		if bad.Load() {
			return "~bad" // a key the flow may not use: admission fails the run
		}
		return "admit:k"
	})
	fk := clock.NewFake(time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC))
	be := memory.New(memory.WithClock(fk))
	opts := []engine.Option{engine.Clock(fk), engine.Poll(10 * time.Millisecond)}
	rep, tr := started(t)
	eng := engine.New(be, append(opts, engine.Observe(func(o workflow.Observed) {
		rep.Observer()(o) // before the count the test waits for
		switch {
		case o.Status == workflow.StatusWaiting:
			waiting.Add(1)
		case o.Status == workflow.StatusFailed:
			failed.Add(1)
		}
	}))...)
	operator := engine.New(be, opts...)
	w := eng.Worker()
	if err := w.Register(admit); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	h, err := admit.Start(ctx, eng, card{Number: secret})
	if err != nil {
		t.Fatal(err)
	}
	idle := func(count *atomic.Int32, want int32, what string) { // all that is due has run, and its notices are told
		t.Helper()
		if err := w.Idle(ctx); err != nil {
			t.Fatal(err)
		}
		if n := count.Load(); n != want {
			t.Fatalf("the run was told %s %d times, want %d", what, n, want)
		}
	}
	idle(&waiting, 1, "waiting")
	bad.Store(true)
	fk.Advance(time.Second) // its nap is over
	idle(&failed, 1, "failed")
	if err := operator.Resume(ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	idle(&failed, 2, "failed")
	if got := len(flushed(t, rep, tr)); got != 2 {
		t.Fatalf("events %d, want 2: the run failed at admission twice", got)
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// TestLongTagCut: a tag value longer than Sentry keeps is cut to 200 bytes
// at the start of a UTF-8 character; a short one is sent whole.
func TestLongTagCut(t *testing.T) {
	long := "a" + strings.Repeat("é", 150) // 301 bytes: byte 200 is inside an "é"
	rep, tr := started(t, sentry.WithLabels(fixedLabels{"tenant": long, "user": "u9"}, "tenant", "user"))
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: errors.New("x"), Left: journal.PassSettled})
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events %d", len(ev))
	}
	got := ev[0].Tags[sentry.TagLabelPrefix+"tenant"]
	if len(got) > 200 || len(got) < 199 || !utf8.ValidString(got) || !strings.HasPrefix(long, got) {
		t.Errorf("tag of %d bytes, valid %v", len(got), utf8.ValidString(got))
	}
	if ev[0].Tags[sentry.TagLabelPrefix+"user"] != "u9" {
		t.Errorf("short tag %q", ev[0].Tags[sentry.TagLabelPrefix+"user"])
	}
}
