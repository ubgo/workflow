package sentry_test

import (
	"errors"
	"strings"
	"testing"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow/sentry"
)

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

// TestLabelKeys: WithLabels refuses a key Sentry would drop as a tag key;
// WithAllLabels sends such a label in the workflow context instead.
func TestLabelKeys(t *testing.T) {
	hub := newHub(t, &transport{})
	for _, k := range []string{"team/name", "a-key-of-18-chars-", "with space"} {
		if _, err := sentry.New(hub, sentry.WithLabels(fixedLabels{}, k)); !errors.Is(err, sentry.ErrLabelKey) {
			t.Errorf("key %q: %v, want ErrLabelKey", k, err)
		}
	}
	for range 50 { // of two bad keys the same one is named each time
		if _, err := sentry.New(hub, sentry.WithLabels(fixedLabels{}, "b b", "a a")); err == nil || !strings.Contains(err.Error(), `"a a"`) {
			t.Fatalf("two bad keys: %v, want the first by name", err)
		}
	}
	if _, err := sentry.New(hub, sentry.WithLabels(fixedLabels{}, "a-key-of-17-chars")); err != nil {
		t.Errorf("a 17-character key: %v", err)
	}
	rep, tr := started(t, sentry.WithAllLabels(fixedLabels{"tenant": "t1", "team/name": "core"}))
	rep.Observer()(failedRun("r"))
	e := flushed(t, rep, tr)[0]
	if e.Tags[sentry.TagLabelPrefix+"tenant"] != "t1" || e.Tags[sentry.TagLabelPrefix+"team/name"] != "" {
		t.Errorf("tags %v", e.Tags)
	}
	if l, _ := e.Contexts[sentry.ContextName]["labels"].(map[string]string); l["team/name"] != "core" || l["tenant"] != "" {
		t.Errorf("context labels %v", e.Contexts[sentry.ContextName]["labels"])
	}
}

// TestLabelTimeoutZero: a zero timeout keeps the default, so labels are read.
func TestLabelTimeoutZero(t *testing.T) {
	rep, tr := started(t, sentry.WithAllLabels(slowLabels{}), sentry.WithLabelTimeout(0))
	rep.Observer()(failedRun("r"))
	ev := flushed(t, rep, tr)
	if len(ev) != 1 || ev[0].Tags[sentry.TagLabelPrefix+"tenant"] != "t1" {
		t.Fatalf("events %d, labels missing", len(ev))
	}
}

// TestANilOptionIsPassedOver: an app may give the nil it has for an option it does not use.
func TestANilOptionIsPassedOver(t *testing.T) {
	if _, err := sentry.New(newHub(t, &transport{}), nil, sentry.WithTries()); err != nil {
		t.Fatal(err)
	}
}
