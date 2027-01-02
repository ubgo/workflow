package sentry_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sentry"
)

// TestTagControlChars: a tag value's newlines, carriage returns and tabs
// become spaces, since Sentry drops a tag that holds one.
func TestTagControlChars(t *testing.T) {
	rep, tr := started(t, sentry.WithLabels(fixedLabels{"tenant": "a\nb\tc\rd"}, "tenant"))
	rep.Observer()(failedRun("r"))
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events %d", len(ev))
	}
	if got := ev[0].Tags[sentry.TagLabelPrefix+"tenant"]; got != "a b c d" {
		t.Errorf("tag %q, want %q", got, "a b c d")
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

// TestContextGenerationAttempt: the "workflow" context carries the run's
// generation and attempt, so two failures of one run can be told apart.
func TestContextGenerationAttempt(t *testing.T) {
	rep, tr := started(t)
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Instance: "i", Generation: 2, Attempt: 3, Status: workflow.StatusFailed, Err: errors.New("x"), Left: journal.PassSettled})
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events %d", len(ev))
	}
	c := ev[0].Contexts[sentry.ContextName]
	if c["generation"] != 2 || c["attempt"] != 3 {
		t.Errorf("context %v, want generation 2 and attempt 3", c)
	}
}

// hostile is an app error whose Error panics, or whose Unwrap returns
// itself.
type hostile struct{ loop bool }

func (h *hostile) Error() string {
	if !h.loop {
		panic("Error panicked")
	}
	return "hostile"
}
func (h *hostile) Unwrap() error {
	if h.loop {
		return h
	}
	return nil
}

// TestHostileError: with WithErrorText the error is sent as the host hands
// it over, so one whose Error panics or whose chain never ends neither
// panics nor hangs the reporter: the first is dropped and logged, the second
// goes out as far as sentry-go reads it, and the next failure still goes out.
func TestHostileError(t *testing.T) {
	for _, h := range []*hostile{{loop: false}, {loop: true}} {
		rep, tr := started(t, sentry.WithErrorText())
		done := make(chan struct{})
		go func() {
			defer close(done)
			rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Status: workflow.StatusFailed, Err: fmt.Errorf("x: %w", h)})
			rep.Observer()(workflow.Observed{Run: "s", Flow: "f", Status: workflow.StatusFailed, Err: errors.New("plain")})
		}()
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Fatalf("loop %v: the observer hangs", h.loop)
		}
		ev := byRun(flushed(t, rep, tr))
		if ev["s"] == nil || (ev["r"] == nil) == h.loop {
			t.Errorf("loop %v: events %v", h.loop, ev)
		}
	}
}

// TestEventPanic: a panic in WithEvent drops that event, is logged, and the
// next one is still sent.
func TestEventPanic(t *testing.T) {
	var log bytes.Buffer
	rep, tr := started(t, sentry.WithLogger(slog.New(slog.NewTextHandler(&log, nil))),
		sentry.WithEvent(func(e *sentrygo.Event, f sentry.Failure) *sentrygo.Event {
			if f.Run == "bad" {
				panic("oops")
			}
			return e
		}))
	rep.Observer()(failedRun("bad"))
	rep.Observer()(failedRun("good"))
	ev := flushed(t, rep, tr)
	if len(ev) != 1 || ev[0].Contexts[sentry.ContextName]["run_id"] != "good" {
		t.Fatalf("events: %d, want the good one", len(ev))
	}
	if !strings.Contains(log.String(), "panicked") {
		t.Errorf("log %q", log.String())
	}
}

// panicHandler is a slog handler that panics on every record.
type panicHandler struct{ slog.Handler }

func (panicHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (panicHandler) Handle(context.Context, slog.Record) error { panic("logger broke") }

// TestLoggerPanic: a logger that panics while a failed send is logged costs
// that event only; the process goes on and later events are sent.
func TestLoggerPanic(t *testing.T) {
	var calls atomic.Int32
	rep, tr := started(t, sentry.WithLogger(slog.New(panicHandler{})), sentry.WithEvent(func(e *sentrygo.Event, _ sentry.Failure) *sentrygo.Event {
		if calls.Add(1) == 1 {
			panic("event broke")
		}
		return e
	}))
	rep.Observer()(failedRun("a"))
	rep.Observer()(failedRun("b"))
	if n := len(flushed(t, rep, tr)); n != 1 {
		t.Fatalf("events %d, want the second one", n)
	}
}

// A logger that panics over labels that could not be read loses its line, and the failure is
// sent without them.
func TestALoggerThatPanicsLosesNoFailure(t *testing.T) {
	rep, tr := started(t, sentry.WithAllLabels(exitLabels{}), sentry.WithLogger(slog.New(panicHandler{})))
	rep.Observer()(failedRun("a"))
	if n := len(flushed(t, rep, tr)); n != 1 {
		t.Errorf("events %d, want the failure", n)
	}
}
