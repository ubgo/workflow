package sentry_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sentry"
)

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
	if e.Tags[sentry.TagKind] != "do" {
		t.Errorf("kind tag %q", e.Tags[sentry.TagKind])
	}
	if e.Tags[sentry.TagAction] != "stripe.charge" || e.Tags[sentry.TagCode] != "payments/declined" || e.Tags[sentry.TagCall] != "charge" {
		t.Errorf("tags %v", e.Tags)
	}
	if got := strings.Join(e.Fingerprint, ","); got != "ubgo-workflow,try,pay,do,,stripe.charge,payments/declined" {
		t.Errorf("fingerprint %s", got)
	}
	for _, v := range e.Tags {
		if strings.Contains(v, "#") {
			t.Errorf("a record key was sent: %q", v)
		}
	}
}

// TestTryAtEnded: a call that failed after its try (no TryErrs entry) is
// timed by the record's end, not by an older try.
func TestTryAtEnded(t *testing.T) {
	rep, tr := started(t, sentry.WithTries())
	ended := time.Date(2021, 5, 1, 12, 0, 0, 0, time.UTC)
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Record: journal.Record{ID: "a", Kind: journal.KindRun, Status: journal.StatusFailed, Tries: 2,
		Ended: ended, Err: &journal.SavedError{Msg: "result would not encode"},
		TryErrs: []journal.SavedError{{Msg: "first", Try: 1, At: ended.Add(-time.Hour)}}}})
	ev := flushed(t, rep, tr)
	if len(ev) != 1 || !ev[0].Timestamp.Equal(ended) {
		t.Fatalf("timestamp %v, want %v", ev[0].Timestamp, ended)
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
// the same instance, generation and attempt is two events, one per stop, as
// doc.go says: nothing is remembered across notices.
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
