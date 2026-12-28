package sentry_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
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
		for i := range 50 {
			obs(failedRun(fmt.Sprint("r", i)))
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

// TestQueuedBeforeStart: nothing is sent before Start or Flush; Flush with
// no Start sends the queue itself; a second Start is refused.
func TestQueuedBeforeStart(t *testing.T) {
	tr := &transport{}
	rep, err := sentry.New(newHub(t, tr))
	if err != nil {
		t.Fatal(err)
	}
	rep.Observer()(failedRun("r1"))
	if len(tr.sent()) != 0 {
		t.Fatal("sent before Start or Flush")
	}
	if ev := flushed(t, rep, tr); len(ev) != 1 {
		t.Fatalf("events after a Flush with no Start: %d, want 1", len(ev))
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()
	rep.Observer()(failedRun("r2"))
	if ev := flushed(t, rep, tr); len(ev) != 2 {
		t.Errorf("events after Start: %d, want 2", len(ev))
	}
	waitFor(t, func() bool { return sentry.Running(rep) })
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

// TestFingerprintSkipsDataIDs: two tries of one action whose ids are built
// from data are one issue.
func TestFingerprintSkipsDataIDs(t *testing.T) {
	rep, tr := started(t, sentry.WithTries())
	for _, id := range []string{"fetch-o1", "fetch-o2"} {
		rep.Observer()(workflow.Observed{Run: "r", Flow: "sync", Record: journal.Record{ID: id, Kind: journal.KindRun,
			Status: journal.StatusFailed, Tries: 1, Err: &journal.SavedError{Msg: "timeout", Code: "timeout"}}})
	}
	ev := flushed(t, rep, tr)
	if len(ev) != 2 {
		t.Fatalf("events: %d", len(ev))
	}
	if a, b := strings.Join(ev[0].Fingerprint, ","), strings.Join(ev[1].Fingerprint, ","); a != b {
		t.Errorf("fingerprints differ: %s vs %s", a, b)
	}
}

// TestShutdownDrain: a failure queued while Start stops, or after it stopped,
// is still sent: Start sends what is queued when its ctx ends, and Flush
// sends what is left with no Start running.
func TestShutdownDrain(t *testing.T) {
	tr := &transport{block: make(chan struct{})}
	rep, err := sentry.New(newHub(t, tr))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()
	rep.Observer()(failedRun("a")) // Start takes it and is stuck sending
	waitFor(t, func() bool { return queueEmptied(rep) })
	rep.Observer()(failedRun("b")) // queued behind it
	cancel()
	close(tr.block)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := len(tr.sent()); n != 2 {
		t.Fatalf("sent at shutdown: %d, want 2", n)
	}
	rep.Observer()(failedRun("c")) // after Start returned
	fctx, fcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer fcancel()
	if !rep.Flush(fctx) {
		t.Fatal("Flush with no Start did not send the rest")
	}
	if n := len(tr.sent()); n != 3 {
		t.Fatalf("sent after Flush: %d, want 3", n)
	}
}

// TestFlushTimeoutTakesNoSlot: a Flush that times out leaves nothing on the
// queue, so the next failure still fits.
func TestFlushTimeoutTakesNoSlot(t *testing.T) {
	tr := &transport{block: make(chan struct{})}
	rep, err := sentry.New(newHub(t, tr), sentry.WithQueue(1))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()
	rep.Observer()(failedRun("a"))
	waitFor(t, func() bool { return queueEmptied(rep) })
	short, scancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer scancel()
	if rep.Flush(short) {
		t.Fatal("Flush done while sending is stuck")
	}
	rep.Observer()(failedRun("b"))
	if d := rep.Dropped(); d != 0 {
		t.Errorf("dropped %d after a timed-out Flush, want 0", d)
	}
	close(tr.block)
	cancel()
	<-done
}

// queueEmptied reports whether Start has taken every queued failure.
func queueEmptied(rep *sentry.Reporter) bool { return sentry.QueueLen(rep) == 0 }

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestFlushCountsBeforeTake: a Flush that reports true has sent every
// failure queued before it, even with many goroutines queueing and
// flushing at once.
func TestFlushCountsBeforeTake(t *testing.T) {
	var seen sync.Map
	rep, _ := started(t, sentry.WithQueue(1<<16), sentry.WithEvent(func(e *sentrygo.Event, f sentry.Failure) *sentrygo.Event {
		seen.Store(f.Run, true)
		return e
	}))
	obs := rep.Observer()
	var misses atomic.Int64
	var wg sync.WaitGroup
	for g := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 3000 {
				id := workflow.RunID(fmt.Sprintf("%d-%d", g, i))
				obs(failedRun(string(id)))
				if rep.Flush(context.Background()) {
					if _, ok := seen.Load(id); !ok {
						misses.Add(1)
					}
				}
			}
		}()
	}
	wg.Wait()
	if n := misses.Load(); n != 0 {
		t.Errorf("Flush reported true %d times with its own failure unsent", n)
	}
}

// cancelOnRead is a LabelSource that ends Start's ctx while it reads, and
// answers only under a live ctx.
type cancelOnRead struct{ cancel context.CancelFunc }

func (s cancelOnRead) Info(ctx context.Context, _ workflow.RunRef) (workflow.RunInfo, error) {
	s.cancel()
	if err := ctx.Err(); err != nil {
		return workflow.RunInfo{}, err
	}
	return workflow.RunInfo{Labels: map[string]string{"tenant": "t1"}}, nil
}

// TestLabelsAtShutdown: the event in flight when Start's ctx ends still
// reads its labels.
func TestLabelsAtShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	tr := &transport{}
	rep, err := sentry.New(newHub(t, tr), sentry.WithAllLabels(cancelOnRead{cancel}))
	if err != nil {
		t.Fatal(err)
	}
	rep.Observer()(failedRun("r"))
	if err := rep.Start(ctx); err != nil {
		t.Fatal(err)
	}
	ev := tr.sent()
	if len(ev) != 1 || ev[0].Tags[sentry.TagLabelPrefix+"tenant"] != "t1" {
		t.Fatalf("events %d, tags %v", len(ev), ev)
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

// TestCodelessTryFingerprint: tries with no code are grouped by flow, kind
// and action, with no Go type of this package in the fingerprint.
func TestCodelessTryFingerprint(t *testing.T) {
	rep, tr := started(t, sentry.WithTries())
	rep.Observer()(workflow.Observed{Run: "r", Flow: "f", Record: journal.Record{ID: "a", Kind: journal.KindDo, Action: "mail.send",
		Status: journal.StatusRetry, Tries: 1, Err: &journal.SavedError{Msg: "boom"}}})
	ev := flushed(t, rep, tr)
	if got := strings.Join(ev[0].Fingerprint, ","); got != "ubgo-workflow,try,f,do,,mail.send," {
		t.Errorf("fingerprint %s", got)
	}
}

// TestFlushOutOfOrder: with two senders, failure 2 can be handed on before
// failure 1. A Flush that came after failure 1 still waits for it.
func TestFlushOutOfOrder(t *testing.T) {
	tr := &transport{block: make(chan struct{}), holdRun: "a"}
	rep, err := sentry.New(newHub(t, tr))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rep.Observer()(failedRun("a"))
	first := make(chan bool, 1)
	go func() { first <- rep.Flush(ctx) }() // no Start: it sends "a" itself and is held
	waitFor(t, func() bool { return sentry.QueueLen(rep) == 0 })
	early := make(chan bool, 1)
	go func() { early <- rep.Flush(ctx) }() // after "a": must wait for it
	time.Sleep(50 * time.Millisecond)
	rep.Observer()(failedRun("b"))
	short, scancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer scancel()
	if rep.Flush(short) { // sends "b", then waits for "a" and gives up
		t.Fatal("a Flush reported done while \"a\" was held")
	}
	if n := len(tr.sent()); n != 1 {
		t.Fatalf("sent %d, want \"b\" alone", n)
	}
	select {
	case <-early:
		t.Fatal("a Flush returned while the failure queued before it was still held")
	default:
	}
	close(tr.block)
	if !<-first || !<-early {
		t.Fatal("a Flush did not finish once sending went on")
	}
	if n := len(tr.sent()); n != 2 {
		t.Fatalf("sent %d, want 2", n)
	}
}

// slowLabels is a LabelSource that takes d per read and answers under a live
// ctx only; with panics set it panics instead.
type slowLabels struct {
	d      time.Duration
	panics bool
}

func (s slowLabels) Info(ctx context.Context, _ workflow.RunRef) (workflow.RunInfo, error) {
	if s.panics {
		panic("label store broke")
	}
	time.Sleep(s.d)
	if err := ctx.Err(); err != nil {
		return workflow.RunInfo{}, err
	}
	return workflow.RunInfo{Labels: map[string]string{"tenant": "t1"}}, nil
}

// steady queues failures faster than they are sent until stop is closed.
func steady(rep *sentry.Reporter, stop <-chan struct{}) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
				for j := range 5 { // faster than any send, even on a loaded machine
					rep.Observer()(failedRun(fmt.Sprintf("later-%d-%d", i, j)))
				}
			}
		}
	}()
	return done
}

// TestFlushStopsAtItsTarget: a Flush with no Start sends what was queued
// before it and returns, while new failures keep coming.
func TestFlushStopsAtItsTarget(t *testing.T) {
	tr := &transport{}
	rep, err := sentry.New(newHub(t, tr), sentry.WithQueue(1<<12), sentry.WithAllLabels(slowLabels{d: 10 * time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	rep.Observer()(failedRun("mine"))
	stop := make(chan struct{})
	done := steady(rep, stop)
	defer func() { close(stop); <-done }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	began := time.Now()
	if !rep.Flush(ctx) {
		t.Fatalf("Flush gave up after %v while new failures kept coming", time.Since(began))
	}
	if took := time.Since(began); took > time.Second {
		t.Fatalf("Flush took %v: it kept sending failures queued after it", took)
	}
}

// TestStartReturnsUnderLoad: Start returns soon after its ctx ends while new
// failures keep coming; those wait on the queue.
func TestStartReturnsUnderLoad(t *testing.T) {
	tr := &transport{}
	rep, err := sentry.New(newHub(t, tr), sentry.WithQueue(1<<12), sentry.WithAllLabels(slowLabels{d: 10 * time.Millisecond}))
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	done := steady(rep, stop)
	defer func() { close(stop); <-done }()
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- rep.Start(ctx) }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-ended:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return under a steady load")
	}
}

var (
	errA = errors.New("a went wrong")
	errB = errors.New("b went wrong")
)

// TestRunFingerprints: with WithErrorText, run failures with no code are
// grouped by their whole first line, as the journal saves it: unrelated ones
// never merge, the same one always does, and a wrap's own text counts.
func TestRunFingerprints(t *testing.T) {
	rep, tr := started(t, sentry.WithErrorText())
	errs := []error{errA, errB, errA, fmt.Errorf("x: %w", errA), errors.Join(errA, errB)}
	for i, err := range errs {
		rep.Observer()(workflow.Observed{Run: workflow.RunID(fmt.Sprint(i)), Flow: "f", Status: workflow.StatusFailed, Err: err})
	}
	ev := flushed(t, rep, tr)
	if len(ev) != len(errs) {
		t.Fatalf("events: %d", len(ev))
	}
	runs := byRun(ev)
	fp := func(i int) string { return strings.Join(runs[fmt.Sprint(i)].Fingerprint, ",") }
	if fp(0) == fp(1) || fp(0) == fp(3) {
		t.Errorf("unrelated failures merged: %s / %s / %s", fp(0), fp(1), fp(3))
	}
	if fp(0) != fp(2) || fp(0) != fp(4) {
		t.Errorf("one failure split: %s / %s / %s", fp(0), fp(2), fp(4))
	}
}

// TestNoClientCounted: a hub with no client counts what it could not send.
func TestNoClientCounted(t *testing.T) {
	rep, err := sentry.New(sentrygo.NewHub(nil, sentrygo.NewScope()))
	if err != nil {
		t.Fatal(err)
	}
	rep.Observer()(failedRun("r"))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if !rep.Flush(ctx) {
		t.Fatal("flush")
	}
	if d := rep.Dropped(); d != 1 {
		t.Errorf("dropped %d, want 1", d)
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

// TestFlushAfterDeadline: a Flush whose ctx has ended sends nothing.
func TestFlushAfterDeadline(t *testing.T) {
	tr := &transport{}
	rep, err := sentry.New(newHub(t, tr))
	if err != nil {
		t.Fatal(err)
	}
	rep.Observer()(failedRun("r"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if rep.Flush(ctx) {
		t.Fatal("Flush reported done with its ctx ended")
	}
	if n := len(tr.sent()); n != 0 {
		t.Fatalf("sent %d after the deadline", n)
	}
}

// stuckLabels is a LabelSource that ignores its ctx and returns only when
// release is closed.
type stuckLabels struct{ release <-chan struct{} }

func (s stuckLabels) Info(context.Context, workflow.RunRef) (workflow.RunInfo, error) {
	<-s.release
	return workflow.RunInfo{Labels: map[string]string{"tenant": "t1"}}, nil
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

// TestDuplicateEnd: a run end the host tells twice is sent once; a pass end
// that wrote nothing is no failure; the same run's next attempt, and an end
// told again after maxEnds others, are sent.
func TestDuplicateEnd(t *testing.T) {
	rep, tr := started(t, sentry.WithQueue(5000))
	end := workflow.Observed{Run: "r", Flow: "f", Instance: "i1", Generation: 1, Attempt: 1, Status: workflow.StatusFailed, Err: errors.New("x"), Left: journal.PassSettled}
	obs := rep.Observer()
	obs(end)
	obs(end)
	for _, left := range []journal.PassLeft{journal.PassGaveBack, journal.PassStopped, journal.PassLeaseLost, journal.PassSettleFailed} {
		obs(workflow.Observed{Run: journal.RunID("gone-" + string(left)), Flow: "f", Instance: "i1", Generation: 1, Attempt: 1, Left: left, Status: workflow.StatusFailed, Err: errors.New("x")})
	}
	next := end
	next.Attempt = 2
	obs(next)
	if got := len(flushed(t, rep, tr)); got != 2 {
		t.Fatalf("events %d, want one per attempt", got)
	}
	rep2, tr2 := started(t, sentry.WithQueue(5000))
	obs = rep2.Observer()
	obs(end)
	for i := range 4096 {
		o := failedRun(fmt.Sprint("other", i))
		o.Left = journal.PassSettled
		obs(o)
	}
	obs(end)
	if got := len(flushed(t, rep2, tr2)); got != 4098 {
		t.Errorf("events %d, want the forgotten end sent again", got)
	}
}
