package sentry_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/sentry"
)

type card struct{ Number string }

const secret = "4111-1111-1111-1111"

var errDeclined = errors.New("declined")

// charging fails its one call on every try, three tries in all.
var charging = workflow.Define("charging", func(ctx workflow.Ctx, in card) (string, error) {
	return workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "", errDeclined },
		workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Second}))
})

func runInline(t *testing.T, rep *sentry.Reporter) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	fake := clock.NewFake(time.Date(2020, 3, 1, 9, 0, 0, 0, time.UTC))
	if _, err := workflow.RunInline(ctx, charging, card{Number: secret}, workflow.Observe(rep.Observer()), workflow.Clock(fake)); err == nil {
		t.Fatal("the flow did not fail")
	}
}

// TestFailedRunInline: by default a failed run is one event, at error level,
// with the fixed tags, the run context and the default fingerprint, and the
// input appears nowhere in it.
func TestFailedRunInline(t *testing.T) {
	rep, tr := started(t)
	runInline(t, rep)
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events: %d, want 1 (the failed run only)", len(ev))
	}
	e := ev[0]
	if e.Level != sentrygo.LevelError {
		t.Errorf("level %q, want error", e.Level)
	}
	want := map[string]string{sentry.TagFlow: "charging", sentry.TagVersion: "1", sentry.TagWhat: "run", sentry.TagStatus: "failed", sentry.TagCall: "charge"}
	for k, v := range want {
		if e.Tags[k] != v {
			t.Errorf("tag %s = %q, want %q", k, e.Tags[k], v)
		}
	}
	if id, _ := e.Contexts[sentry.ContextName]["run_id"].(string); id == "" {
		t.Error("no run_id in the workflow context")
	}
	if len(e.Fingerprint) == 0 || e.Fingerprint[0] != "ubgo-workflow" || e.Fingerprint[2] != "charging" || strings.Contains(strings.Join(e.Fingerprint, ","), "#") {
		t.Errorf("fingerprint %v", e.Fingerprint)
	}
	if x := e.Exception[len(e.Exception)-1]; !strings.HasPrefix(x.Value, "charge#0: ") || strings.Contains(x.Value, "declined") || x.Type != "*workflow.CallError" {
		t.Errorf("exception %+v, want the call's key and type, no text", x)
	}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), secret) {
		t.Error("the event carries the input")
	}
}

// TestTriesInline: WithTries adds one warning event per failed try, the
// retried ones and the last, before the run's own event; WithErrorText sends
// the try's text.
func TestTriesInline(t *testing.T) {
	rep, tr := started(t, sentry.WithTries(), sentry.WithErrorText())
	runInline(t, rep)
	ev := flushed(t, rep, tr)
	if len(ev) != 4 {
		t.Fatalf("events: %d, want 3 tries and the run", len(ev))
	}
	for i, e := range ev[:3] {
		if e.Tags[sentry.TagWhat] != "try" || e.Level != sentrygo.LevelWarning || e.Tags[sentry.TagCall] != "charge" {
			t.Errorf("event %d: what %q level %q call %q", i, e.Tags[sentry.TagWhat], e.Level, e.Tags[sentry.TagCall])
		}
		if got := e.Contexts[sentry.ContextName]["try"]; got != i+1 {
			t.Errorf("event %d: try %v, want %d", i, got, i+1)
		}
		status := "retry"
		if i == 2 {
			status = "failed"
		}
		if e.Tags[sentry.TagStatus] != status {
			t.Errorf("event %d: status %q, want %q", i, e.Tags[sentry.TagStatus], status)
		}
		if x := e.Exception[len(e.Exception)-1]; x.Value != "declined" || x.Type != "run" {
			t.Errorf("event %d: exception %+v, want the try's error and kind", i, x)
		}
		if e.Timestamp.IsZero() || e.Timestamp.Year() != 2020 {
			t.Errorf("event %d: timestamp %v, want the host clock's", i, e.Timestamp)
		}
	}
	if ev[3].Tags[sentry.TagWhat] != "run" {
		t.Errorf("last event is a %q, want the run", ev[3].Tags[sentry.TagWhat])
	}
}

// TestLevelsAndEvent: WithLevels sets both levels, WithFingerprint replaces
// the grouping and WithEvent may change or drop an event.
func TestLevelsAndEvent(t *testing.T) {
	rep, tr := started(t, sentry.WithTries(),
		sentry.WithLevels(sentrygo.LevelFatal, sentrygo.LevelInfo),
		sentry.WithFingerprint(func(f sentry.Failure) []string { return []string{"mine", string(f.What)} }),
		sentry.WithEvent(func(e *sentrygo.Event, f sentry.Failure) *sentrygo.Event {
			if f.What == sentry.WhatTry && f.Try == 2 {
				return nil
			}
			e.Tags["seen"] = "yes"
			return e
		}))
	runInline(t, rep)
	ev := flushed(t, rep, tr)
	if len(ev) != 3 {
		t.Fatalf("events: %d, want 3 (the second try dropped)", len(ev))
	}
	for _, e := range ev {
		level := sentrygo.LevelInfo
		if e.Tags[sentry.TagWhat] == "run" {
			level = sentrygo.LevelFatal
		}
		if e.Level != level || e.Tags["seen"] != "yes" || len(e.Fingerprint) != 2 || e.Fingerprint[0] != "mine" {
			t.Errorf("event %s: level %q seen %q fingerprint %v", e.Tags[sentry.TagWhat], e.Level, e.Tags["seen"], e.Fingerprint)
		}
	}
}

// panicky panics in its body, a nil map write, as deep in its stack as its
// input is long: one panic, many stacks.
var panicky = workflow.Define("counter", func(ctx workflow.Ctx, in card) (string, error) {
	deep(len(in.Number))
	return "", nil
})

func deep(n int) {
	if n > 0 {
		deep(n - 1)
		return
	}
	var m map[string]int
	m["x"]++ //lint:ignore SA5000 the panic is the test
}

// pointing panics with a fresh pointer in its message.
var pointing = workflow.Define("pointing", func(ctx workflow.Ctx, in card) (string, error) {
	panic(fmt.Sprintf("bad state at %p", new(card)))
})

// TestPanicFingerprint: one panic, run twice with two stacks, is one
// issue, and the fingerprint holds a hash, never the panic's text or stack.
// WithErrorText, since without it a panic is known by its type alone.
func TestPanicFingerprint(t *testing.T) {
	for _, fl := range []workflow.Flow[card, string]{panicky, pointing} {
		rep, tr := started(t, sentry.WithErrorText())
		for _, number := range []string{"1", "22"} { // two stacks
			if _, err := workflow.RunInline(context.Background(), fl, card{Number: number}, workflow.Observe(rep.Observer())); err == nil {
				t.Fatal("the flow did not fail")
			}
		}
		ev := flushed(t, rep, tr)
		if len(ev) != 2 {
			t.Fatalf("%s: events: %d, want 2", fl.Name(), len(ev))
		}
		a, b := strings.Join(ev[0].Fingerprint, ","), strings.Join(ev[1].Fingerprint, ",")
		if a != b {
			t.Errorf("%s: one panic, two fingerprints:\n%s\n%s", fl.Name(), a, b)
		}
		if len(a) > 120 || strings.Contains(a, "panic") || strings.Contains(a, "goroutine") {
			t.Errorf("%s: the fingerprint carries text: %s", fl.Name(), a)
		}
	}
}

// snoozer asks to snooze past its policy's Until at once.
var snoozer = workflow.Define("snoozer", func(ctx workflow.Ctx, in card) (string, error) {
	return workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "", workflow.Snooze(time.Hour) },
		workflow.Retry(workflow.RetryPolicy{Attempts: 3, Until: time.Minute}))
})

// TestSnoozePastLimit: a snooze past its limit fails the call, so WithTries
// reports it once as the call's last, at the time the call failed.
func TestSnoozePastLimit(t *testing.T) {
	rep, tr := started(t, sentry.WithTries())
	fake := clock.NewFake(time.Date(2020, 3, 1, 9, 0, 0, 0, time.UTC))
	if _, err := workflow.RunInline(context.Background(), snoozer, card{Number: secret}, workflow.Observe(rep.Observer()), workflow.Clock(fake)); err == nil {
		t.Fatal("the flow did not fail")
	}
	ev := flushed(t, rep, tr)
	if len(ev) != 2 || ev[0].Tags[sentry.TagWhat] != "try" || ev[1].Tags[sentry.TagWhat] != "run" {
		t.Fatalf("events: %d, want the call's failure and the run's", len(ev))
	}
	if e := ev[0]; e.Tags[sentry.TagStatus] != "failed" || e.Timestamp.Year() != 2020 {
		t.Errorf("status %q at %v, want failed at the host clock's time", e.Tags[sentry.TagStatus], e.Timestamp)
	}
}
