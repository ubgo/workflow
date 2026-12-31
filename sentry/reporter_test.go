package sentry_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow/sentry"
)

// TestNoHub: no global hub is ever used.
func TestNoHub(t *testing.T) {
	if _, err := sentry.New(nil); !errors.Is(err, sentry.ErrNoHub) {
		t.Fatalf("New(nil): %v, want ErrNoHub", err)
	}
}

// TestNeverBlocks: with nothing sending, the observer returns at once, keeps
// a full queue and drops and counts every failure past it.
func TestNeverBlocks(t *testing.T) {
	rep, tr := started(t)
	obs := rep.Observer()
	finished := make(chan struct{})
	go func() {
		for i := range sentry.QueueSize + 50 {
			obs(failedRun(fmt.Sprint("r", i)))
		}
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("the observer blocked")
	}
	if d, n := rep.Dropped(), sentry.QueueLen(rep); d != 50 || n != sentry.QueueSize {
		t.Fatalf("dropped %d, queued %d: want 50 dropped and a full queue", d, n)
	}
	if n := len(flushed(t, rep, tr)); n != sentry.QueueSize {
		t.Errorf("sent %d, want the %d queued", n, sentry.QueueSize)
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

// TestQueuedBeforeStart: nothing is sent before Start or Flush; Flush with
// no Start sends the queue itself; Start sends while it runs and returns nil
// when its ctx ends.
func TestQueuedBeforeStart(t *testing.T) {
	tr := &transport{came: make(chan struct{}, 2)}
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
	<-tr.came
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()
	rep.Observer()(failedRun("r2"))
	receive(t, tr.came, "Start sends the second failure")
	stop()
	if err := <-done; err != nil {
		t.Errorf("Start: %v", err)
	}
	if ev := flushed(t, rep, tr); len(ev) != 2 { // the send may outlive Start
		t.Fatalf("events after Start: %d, want 2", len(ev))
	}
}

// TestStartStuckTransport: Start returns when its ctx ends, though its send
// is stuck in the transport.
func TestStartStuckTransport(t *testing.T) {
	tr := &transport{block: make(chan struct{}), came: make(chan struct{}, 1)}
	defer close(tr.block)
	rep, err := sentry.New(newHub(t, tr))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()
	rep.Observer()(failedRun("r"))
	receive(t, tr.came, "the send reaches the transport")
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return when its ctx ended")
	}
}

// TestStartEndedSendsNothing: a Start whose ctx has ended sends nothing and
// leaves the queue for Flush, though a failure is ready beside ctx.Done.
func TestStartEndedSendsNothing(t *testing.T) {
	rep, tr := started(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rep.Observer()(failedRun("r"))
	for range 50 { // select picks at random between two ready cases
		if err := rep.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n, left := len(tr.sent()), sentry.QueueLen(rep); n != 0 || left != 1 {
		t.Fatalf("sent %d, left %d: want nothing sent and the failure still queued", n, left)
	}
}

// TestFlushEndsWithCtx: Flush returns false soon after its ctx ends, though
// a label source never answers, and leaves the rest queued.
func TestFlushEndsWithCtx(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	rep, tr := started(t, sentry.WithLabels(stuckLabels{release: release}, "tenant"), sentry.WithLabelTimeout(time.Second))
	for i := range 30 {
		rep.Observer()(failedRun(fmt.Sprint("r", i)))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	begun := time.Now()
	if rep.Flush(ctx) {
		t.Fatal("Flush reported done though its ctx ended")
	}
	if took := time.Since(begun); took > 1500*time.Millisecond {
		t.Fatalf("Flush ran %v, want about its 300ms ctx", took)
	}
	if sent, left := len(tr.sent()), sentry.QueueLen(rep); sent+left > 30 || left < 25 {
		t.Fatalf("sent %d, left %d: want most left queued (a stuck send is left running)", sent, left)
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

// TestFlushStuckTransport: a transport that never returns keeps Flush no
// longer than its ctx; the stuck send is left running.
func TestFlushStuckTransport(t *testing.T) {
	tr := &transport{block: make(chan struct{})}
	defer close(tr.block)
	rep, err := sentry.New(newHub(t, tr))
	if err != nil {
		t.Fatal(err)
	}
	rep.Observer()(failedRun("r"))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	done := make(chan bool, 1)
	go func() { done <- rep.Flush(ctx) }()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("Flush reported done with its send stuck")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Flush did not return when its ctx ended")
	}
}

// TestFlushWaitsForSlowSend: a send Start left running when its ctx ended,
// in its label read, is waited for by Flush, there and in WithEvent, and goes
// out with its labels.
func TestFlushWaitsForSlowSend(t *testing.T) {
	tr := &transport{}
	labels, event := newGate(), newGate()
	rep, err := sentry.New(newHub(t, tr), sentry.WithAllLabels(slowLabels{at: labels}),
		sentry.WithEvent(func(e *sentrygo.Event, _ sentry.Failure) *sentrygo.Event {
			event.pass()
			return e
		}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()
	rep.Observer()(failedRun("r"))
	receive(t, labels.came, "the label read begins")
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	waits := func(where string) { // a Flush that did not wait would report done at once
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		if rep.Flush(ctx) {
			t.Fatalf("Flush reported done with a send still in its %s", where)
		}
	}
	waits("label read")
	close(labels.open)
	receive(t, event.came, "the event is built")
	waits("WithEvent")
	close(event.open)
	fctx, fcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer fcancel()
	if !rep.Flush(fctx) {
		t.Fatal("Flush reported not done")
	}
	ev := tr.sent()
	if len(ev) != 1 || ev[0].Tags[sentry.TagLabelPrefix+"tenant"] != "t1" {
		t.Fatalf("events %d, want the slow one with its labels", len(ev))
	}
}

// TestFlushBesideStart: a Flush beside a running Start never returns true
// before a failure Start took is sent: a taken failure is always counted.
func TestFlushBesideStart(t *testing.T) {
	for i := range 500 {
		tr := &transport{}
		rep, err := sentry.New(newHub(t, tr))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- rep.Start(ctx) }()
		rep.Observer()(failedRun("r"))
		fctx, fcancel := context.WithTimeout(context.Background(), 5*time.Second)
		ok := rep.Flush(fctx)
		fcancel()
		n := len(tr.sent())
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if !ok || n != 1 {
			t.Fatalf("run %d: Flush %v with %d events sent, want true and 1", i, ok, n)
		}
	}
}
