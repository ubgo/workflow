package sentry_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sentry"
)

// job is a plain job: it fails with no saved call, so only its body tried.
var job = workflow.Define("mailer", func(ctx workflow.Ctx, in card) (string, error) {
	return "", errors.New("smtp down")
})

// runOnEngine starts job on the memory engine with these labels and waits
// for it to fail, with rep's observer on the engine.
func runOnEngine(t *testing.T, opts func(*engine.Engine) []sentry.Option, labels map[string]string) (*sentry.Reporter, *transport) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var rep *sentry.Reporter
	eng := engine.New(memory.New(), engine.Poll(10*time.Millisecond), engine.Observe(func(o workflow.Observed) { rep.Observer()(o) }))
	rep, tr := started(t, opts(eng)...)
	w := eng.Worker()
	if err := w.Register(job); err != nil {
		t.Fatal(err)
	}
	errc := make(chan error, 1)
	go func() { errc <- w.Start(ctx) }()
	h, err := job.Start(ctx, eng, card{Number: secret}, workflow.Labels(labels))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); err == nil {
		t.Fatal("the job did not fail")
	}
	if err := w.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	return rep, tr
}

// TestEngineFailedJob: on the engine a failed plain job is one event, and its
// labels stay out unless chosen.
func TestEngineFailedJob(t *testing.T) {
	rep, tr := runOnEngine(t, func(*engine.Engine) []sentry.Option { return nil }, map[string]string{"tenant": "t1"})
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events: %d, want 1", len(ev))
	}
	if ev[0].Tags[sentry.TagFlow] != "mailer" || ev[0].Tags[sentry.TagStatus] != "failed" {
		t.Errorf("tags %v", ev[0].Tags)
	}
	if _, ok := ev[0].Tags[sentry.TagLabelPrefix+"tenant"]; ok {
		t.Error("a label was sent without WithLabels")
	}
}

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
