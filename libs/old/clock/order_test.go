package clock

import (
	"testing"
	"time"
)

// One Advance past several timers fires them by their deadlines, not in the order they
// were made: the timers here share a channel, which keeps that order.
func TestOneAdvanceFiresTimersInDeadlineOrder(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f, c := NewFake(now), make(chan time.Time, 3)
	for _, d := range []time.Duration{3 * time.Hour, time.Hour, 2 * time.Hour} {
		f.NewTimer(d).(*fakeTimer).c = c
	}
	f.Advance(4 * time.Hour)
	if len(c) != 3 {
		t.Fatalf("%d timers fired, want 3", len(c))
	}
	for n := 1; n <= 3; n++ {
		if at, want := <-c, now.Add(time.Duration(n)*time.Hour); !at.Equal(want) {
			t.Errorf("timer %d to fire was due at %v, want %v", n, at, want)
		}
	}
}
