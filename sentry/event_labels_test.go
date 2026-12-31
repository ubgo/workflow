package sentry_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sentry"
)

// TestEngineLabels: WithLabels sends the chosen labels, read from the engine,
// and only those; WithAllLabels sends every one.
func TestEngineLabels(t *testing.T) {
	labels := map[string]string{"tenant": "t1", "user": "u9"}
	rep, tr := runOnEngine(t, func(e *engine.Engine) []sentry.Option { return []sentry.Option{sentry.WithLabels(e, "tenant")} }, labels)
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events: %d, want 1", len(ev))
	}
	if ev[0].Tags[sentry.TagLabelPrefix+"tenant"] != "t1" {
		t.Errorf("tenant tag %q, want t1", ev[0].Tags[sentry.TagLabelPrefix+"tenant"])
	}
	if _, ok := ev[0].Tags[sentry.TagLabelPrefix+"user"]; ok {
		t.Error("a label not chosen was sent")
	}
	rep, tr = runOnEngine(t, func(e *engine.Engine) []sentry.Option { return []sentry.Option{sentry.WithAllLabels(e)} }, labels)
	ev = flushed(t, rep, tr)
	if len(ev) != 1 || ev[0].Tags[sentry.TagLabelPrefix+"user"] != "u9" || ev[0].Tags[sentry.TagLabelPrefix+"tenant"] != "t1" {
		t.Errorf("with every label: %d events, tags %v", len(ev), ev[0].Tags)
	}
}

// labelErr is a LabelSource that fails.
type labelErr struct{}

func (labelErr) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	return workflow.RunInfo{}, errors.New("store down")
}

// TestLabelReadFails: a failed label read sends the event without labels.
func TestLabelReadFails(t *testing.T) {
	rep, tr := started(t, sentry.WithAllLabels(labelErr{}))
	rep.Observer()(failedRun("r"))
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events: %d, want 1", len(ev))
	}
	for k := range ev[0].Tags {
		if strings.HasPrefix(k, sentry.TagLabelPrefix) {
			t.Errorf("label tag %s", k)
		}
	}
}

// TestLabelPanic: a label source that panics costs the labels, not the event.
func TestLabelPanic(t *testing.T) {
	rep, tr := started(t, sentry.WithAllLabels(slowLabels{panics: true}))
	rep.Observer()(failedRun("r"))
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events %d, want 1 without labels", len(ev))
	}
	if _, ok := ev[0].Tags[sentry.TagLabelPrefix+"tenant"]; ok {
		t.Error("labels from a panicking source")
	}
}

// TestLabelSourceNeverReturns: a source that ignores its ctx holds each event
// up for the label timeout only, and the event goes out without labels.
func TestLabelSourceNeverReturns(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	rep, tr := started(t, sentry.WithAllLabels(stuckLabels{release: release}), sentry.WithLabelTimeout(50*time.Millisecond))
	rep.Observer()(failedRun("a"))
	rep.Observer()(failedRun("b"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if !rep.Flush(ctx) {
		t.Fatal("the sender is stuck on the label source")
	}
	ev := tr.sent()
	if len(ev) != 2 {
		t.Fatalf("events: %d, want 2", len(ev))
	}
	for _, e := range ev {
		if e.Tags[sentry.TagLabelPrefix+"tenant"] != "" {
			t.Errorf("tags %v", e.Tags)
		}
	}
}

// exitLabels is a LabelSource that leaves its goroutine by runtime.Goexit.
type exitLabels struct{}

func (exitLabels) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	runtime.Goexit()
	return workflow.RunInfo{}, nil
}

// TestLabelSourceGoexit: a source that leaves by runtime.Goexit counts as a
// failed read, logged, and the event goes out at once without labels.
func TestLabelSourceGoexit(t *testing.T) {
	var log bytes.Buffer
	rep, tr := started(t, sentry.WithAllLabels(exitLabels{}), sentry.WithLogger(slog.New(slog.NewTextHandler(&log, nil))))
	rep.Observer()(failedRun("r"))
	if ev := flushed(t, rep, tr); len(ev) != 1 {
		t.Fatalf("events %d, want 1", len(ev))
	}
	if !strings.Contains(log.String(), "did not return") {
		t.Errorf("log %q", log.String())
	}
}
