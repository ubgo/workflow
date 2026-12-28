package sentry_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sentry"
)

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

// TestStartStuckTransport: Start returns when its ctx ends, though its send
// is stuck in the transport.
func TestStartStuckTransport(t *testing.T) {
	tr := &transport{block: make(chan struct{})}
	defer close(tr.block)
	rep, err := sentry.New(newHub(t, tr))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rep.Start(ctx) }()
	rep.Observer()(failedRun("r"))
	waitFor(t, func() bool { return sentry.QueueLen(rep) == 0 })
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

// TestTryTextOptIn: a try's event sends no error text by default, only its
// call's id; WithErrorText sends the saved text.
func TestTryTextOptIn(t *testing.T) {
	try := workflow.Observed{Run: "r", Flow: "f", Record: journal.Record{Key: "charge#0", ID: "charge", Kind: journal.KindDo, Action: "card.charge",
		Status: journal.StatusRetry, Tries: 1, Err: &journal.SavedError{Msg: "card " + secret + " declined"}}}
	for _, text := range []bool{false, true} {
		opts := []sentry.Option{sentry.WithTries()}
		if text {
			opts = append(opts, sentry.WithErrorText())
		}
		rep, tr := started(t, opts...)
		rep.Observer()(try)
		ev := flushed(t, rep, tr)
		if len(ev) != 1 {
			t.Fatalf("events %d", len(ev))
		}
		v := lastException(ev[0]).Value
		if sent := strings.Contains(v, secret); sent != text {
			t.Errorf("WithErrorText %v: the text sent %v: %q", text, sent, v)
		}
		if !text && !strings.HasPrefix(v, "charge: the try failed") {
			t.Errorf("withheld try text %q", v)
		}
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
