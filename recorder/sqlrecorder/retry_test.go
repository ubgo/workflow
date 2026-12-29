package sqlrecorder

import (
	"context"
	"testing"
	"time"
)

// The pause between tries grows, never passes its maximum however many
// retries the app asks for, and is never zero.
func TestPauseBound(t *testing.T) {
	for try, want := range map[int]time.Duration{
		1: time.Millisecond, 2: 2 * time.Millisecond, 6: 32 * time.Millisecond, 7: pauseMax, 10_000: pauseMax,
	} {
		if got := pauseBound(try); got != want {
			t.Errorf("retry %d: %s, want %s", try, got, want)
		}
	}
}

// A pause ends when its ctx does.
func TestPauseEndsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if pause(ctx, time.Hour) {
		t.Fatal("the pause went on after its ctx ended")
	}
	if !pause(context.Background(), time.Microsecond) {
		t.Fatal("a pause that ran out reported an ended ctx")
	}
}
