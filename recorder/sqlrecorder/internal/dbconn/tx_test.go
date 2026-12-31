package dbconn

import (
	"context"
	"errors"
	"testing"
	"time"
)

// A pause ends when its ctx does.
func TestPauseEndsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if pause(ctx, time.Hour) || pause(ctx, 0) {
		t.Fatal("the pause went on after its ctx ended")
	}
	if !pause(context.Background(), time.Microsecond) {
		t.Fatal("a pause that ran out reported an ended ctx")
	}
}

// What outlives a ctx ends one write timeout after it, and not before the
// ctx did; with no timeout it does not end.
func TestOutlive(t *testing.T) {
	const timeout = 100 * time.Millisecond
	ctx, end := context.WithCancel(context.Background())
	out, cancel := (&Pool{set: Settings{Timeout: timeout}}).Outlive(ctx)
	defer cancel()
	never, cancel := (&Pool{}).Outlive(ctx)
	defer cancel()
	if !pause(out, 3*timeout) {
		t.Fatal("it ended while its ctx lived")
	}
	end()
	if start := time.Now(); pause(out, 50*timeout) || time.Since(start) < timeout {
		t.Fatalf("it ended after %s, want %s", time.Since(start), timeout)
	}
	if cause := context.Cause(out); !errors.Is(cause, errSlow) || !errors.Is(cause, context.Canceled) {
		t.Fatal(cause)
	}
	if never.Err() != nil {
		t.Fatal("with no write timeout it ended")
	}
}
