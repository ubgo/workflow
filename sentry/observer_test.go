package sentry_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sentry"
)

func failedRun(id string) workflow.Observed {
	return workflow.Observed{Run: workflow.RunID(id), Flow: "f", Version: 1, Status: workflow.StatusFailed, Err: errors.New("boom")}
}

// TestChanged: a changed run is reported only with WithChanged.
func TestChanged(t *testing.T) {
	changed := workflow.Observed{Run: "r1", Flow: "f", Version: 2, Status: workflow.StatusChanged, Err: errors.New("the code does not fit")}
	rep, tr := started(t)
	rep.Observer()(changed)
	if ev := flushed(t, rep, tr); len(ev) != 0 {
		t.Fatalf("events without WithChanged: %d, want 0", len(ev))
	}
	rep, tr = started(t, sentry.WithChanged())
	rep.Observer()(changed)
	ev := flushed(t, rep, tr)
	if len(ev) != 1 || ev[0].Tags[sentry.TagStatus] != "changed" || ev[0].Level != sentrygo.LevelError {
		t.Fatalf("events with WithChanged: %d", len(ev))
	}
}

// TestQuiet: nothing but a failure is reported, even with every option: not a
// status other than failed, not a snooze, not a failed Call, not an Event.
func TestQuiet(t *testing.T) {
	rep, tr := started(t, sentry.WithTries(), sentry.WithChanged())
	obs := rep.Observer()
	for _, s := range []workflow.RunStatus{workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting, workflow.StatusDone, workflow.StatusCancelled} {
		obs(workflow.Observed{Run: "r", Flow: "f", Status: s, Err: errors.New("x")})
	}
	bad := &journal.SavedError{Msg: "x"}
	for _, r := range []journal.Record{
		{ID: "a", Kind: journal.KindDo, Status: journal.StatusSnooze, Err: bad},
		{ID: "b", Kind: journal.KindDo, Status: journal.StatusDone},
		{ID: "c", Kind: journal.KindCall, Status: journal.StatusFailed, Err: bad},
		{ID: "d", Kind: journal.KindEvent, Status: journal.StatusDone},
		{ID: "e", Kind: journal.KindRun, Status: journal.StatusRunning},
	} {
		obs(workflow.Observed{Run: "r", Flow: "f", Record: r})
	}
	if ev := flushed(t, rep, tr); len(ev) != 0 {
		t.Fatalf("events: %d, want 0", len(ev))
	}
}

// TestTryRecord: a failed Do try carries its id, action, code and try, and
// the code groups it.
func TestTryRecord(t *testing.T) {
	rep, tr := started(t, sentry.WithTries())
	rep.Observer()(workflow.Observed{Run: "r", Flow: "pay", Record: journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "stripe.charge",
		Status: journal.StatusRetry, Tries: 2, Err: &journal.SavedError{Msg: "card declined", Code: "payments/declined"}}})
	ev := flushed(t, rep, tr)
	if len(ev) != 1 {
		t.Fatalf("events: %d", len(ev))
	}
	e := ev[0]
	if e.Tags[sentry.TagAction] != "stripe.charge" || e.Tags[sentry.TagCode] != "payments/declined" || e.Tags[sentry.TagCall] != "charge" {
		t.Errorf("tags %v", e.Tags)
	}
	if got := strings.Join(e.Fingerprint, ","); got != "ubgo-workflow,try,pay,charge,payments/declined" {
		t.Errorf("fingerprint %s", got)
	}
	for _, v := range e.Tags {
		if strings.Contains(v, "#") {
			t.Errorf("a record key was sent: %q", v)
		}
	}
}

// TestNeverBlocks: while sending is stuck the observer returns at once,
// queues up to WithQueue and drops the rest, counted.
func TestNeverBlocks(t *testing.T) {
	tr := &transport{block: make(chan struct{})}
	rep, err := sentry.New(newHub(t, tr), sentry.WithQueue(2))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()
	obs := rep.Observer()
	finished := make(chan struct{})
	go func() {
		for range 50 {
			obs(failedRun("r"))
		}
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the observer blocked")
	}
	if d := rep.Dropped(); d < 50-2-1 {
		t.Errorf("dropped %d, want at least 47", d)
	}
	close(tr.block)
	fctx, fcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer fcancel()
	if !rep.Flush(fctx) {
		t.Fatal("flush timed out")
	}
	if n := int64(len(tr.sent())); n+rep.Dropped() != 50 {
		t.Errorf("sent %d + dropped %d, want 50", n, rep.Dropped())
	}
	cancel()
	<-done
}

// TestQueuedBeforeStart: failures wait for Start; Flush without Start gives up
// when its ctx ends.
func TestQueuedBeforeStart(t *testing.T) {
	tr := &transport{}
	rep, err := sentry.New(newHub(t, tr))
	if err != nil {
		t.Fatal(err)
	}
	rep.Observer()(failedRun("r1"))
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if rep.Flush(short) {
		t.Fatal("Flush reported done with no Start")
	}
	if len(tr.sent()) != 0 {
		t.Fatal("sent before Start")
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()
	if ev := flushed(t, rep, tr); len(ev) != 1 {
		t.Errorf("events after Start: %d, want 1", len(ev))
	}
	if err := rep.Start(ctx); !errors.Is(err, sentry.ErrStarted) {
		t.Errorf("a second Start: %v, want ErrStarted", err)
	}
	stop()
	if err := <-done; err != nil {
		t.Errorf("Start: %v", err)
	}
}

// TestNoHub: no global hub is ever used.
func TestNoHub(t *testing.T) {
	if _, err := sentry.New(nil); !errors.Is(err, sentry.ErrNoHub) {
		t.Fatalf("New(nil): %v, want ErrNoHub", err)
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
