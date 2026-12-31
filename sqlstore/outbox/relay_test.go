package outbox

import (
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
	if got := (&Relay{max: time.Second}).backoff(3); got != 0 {
		t.Errorf("zero initial: %s, want 0", got)
	}
}
