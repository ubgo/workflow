package sentry_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sentry"
)

// TestShutdownDrainBounded: with a label source that never answers, Start
// returns within its shutdown drain after ctx ends, and every failure it did
// not send is dropped and counted.
func TestShutdownDrainBounded(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	tr := &transport{}
	rep, err := sentry.New(newHub(t, tr), sentry.WithLabels(stuckLabels{release: release}, "tenant"),
		sentry.WithLabelTimeout(200*time.Millisecond), sentry.WithShutdownDrain(300*time.Millisecond), sentry.WithQueue(64))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 30 {
		rep.Observer()(failedRun(fmt.Sprint("r", i)))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	begun := time.Now()
	if err := rep.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begun); took > 1500*time.Millisecond {
		t.Fatalf("Start ran %v after its ctx ended, want about the 300ms drain", took)
	}
	sent, dropped := len(tr.sent()), rep.Dropped()
	if sent+int(dropped) != 30 || dropped < 25 || sentry.QueueLen(rep) != 0 {
		t.Fatalf("sent %d, dropped %d, left %d: want 30 in all, most dropped, none left", sent, dropped, sentry.QueueLen(rep))
	}
	fctx, fcancel := context.WithTimeout(context.Background(), time.Second)
	defer fcancel()
	if !rep.Flush(fctx) {
		t.Error("a Flush after the drain waited for dropped failures")
	}
}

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
