package outbox

import (
	"math"
	"testing"
	"time"
)

// TestBackoff: the wait doubles with each failed start and never passes max; a zero
// initial does not wait.
func TestBackoff(t *testing.T) {
	r := &Relay{initial: time.Second, max: 5 * time.Second}
	for n, want := range map[int64]time.Duration{
		1:  time.Second,
		2:  2 * time.Second,
		3:  4 * time.Second,
		4:  5 * time.Second,
		40: 5 * time.Second,
	} {
		if got := r.backoff(n); got != want {
			t.Errorf("backoff(%d) = %s, want %s", n, got, want)
		}
	}
	far := &Relay{initial: time.Hour, max: math.MaxInt64}
	for _, n := range []int64{40, 1000} { // twice the wait is more than a Duration holds
		if got := far.backoff(n); got != math.MaxInt64 {
			t.Errorf("backoff(%d) without a bound = %s, want the longest", n, got)
		}
	}
	if got := (&Relay{max: time.Second}).backoff(3); got != 0 {
		t.Errorf("zero initial: %s, want 0", got)
	}
}
