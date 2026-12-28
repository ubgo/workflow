package sentry_test

import (
	"errors"
	"strings"
	"testing"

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

// TestWithheldNamesStatus: a changed run's withheld error says changed, not
// failed, with and without a call key; a failed one still says failed.
func TestWithheldNamesStatus(t *testing.T) {
	rep, tr := started(t, sentry.WithChanged())
	obs := rep.Observer()
	obs(workflow.Observed{Run: "c", Flow: "f", Status: workflow.StatusChanged, Err: errors.New("x")})
	obs(workflow.Observed{Run: "k", Flow: "f", Status: workflow.StatusChanged, Err: errors.New("x"), Call: "pay#0"})
	obs(workflow.Observed{Run: "f", Flow: "f", Status: workflow.StatusFailed, Err: errors.New("x"), Call: "pay#0"})
	ev := byRun(flushed(t, rep, tr))
	for _, run := range []string{"c", "k"} {
		if v := lastException(ev[run]).Value; !strings.Contains(v, "changed") || strings.Contains(v, "failed") {
			t.Errorf("run %s: %q, want it to say changed", run, v)
		}
	}
	if v := lastException(ev["f"]).Value; !strings.HasPrefix(v, "pay#0: the call failed") {
		t.Errorf("failed run: %q", v)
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
