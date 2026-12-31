package backendtest_test

import (
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/memory"
)

// TestTheInvariantSearchClosesItsBackends: a round of the invariant test closes
// what it opened before the next one opens its own. The usual three seconds are
// one round, so a longer run is needed to see it.
func TestTheInvariantSearchClosesItsBackends(t *testing.T) {
	made, open := 0, 0
	h := backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		made, open = made+1, open+1
		t.Cleanup(func() { open-- })
		if open > 1 {
			t.Errorf("round %d opens its backend while %d of earlier rounds are open", made, open-1)
		}
		return memory.New(memory.WithClock(c))
	}}
	backendtest.InvariantRounds(t, h, 1, 2, time.Second, 100*time.Millisecond)
	if made < 2 {
		t.Fatalf("%d rounds, too few to show anything", made)
	}
}

// TestTheInvariantSearchDoesWhatItSays: resets, resumes and the rest are refused at some
// moments, and a test in which each one is refused would show nothing.
func TestTheInvariantSearchDoesWhatItSays(t *testing.T) {
	h := backendtest.Harness{New: func(_ *testing.T, c clock.Clock) backend.Backend { return memory.New(memory.WithClock(c)) }}
	did := map[string]int{}
	all := []string{"reset", "reset a child", "resumed", "continued", "paused", "cancelled", "signalled", "limit changed", "worker stopped", "stalled"}
	for seed := range int64(30) {
		for what, n := range backendtest.InvariantRounds(t, h, 1000*(seed+1), 1, time.Second, time.Second) {
			did[what] += n
		}
		if !slices.ContainsFunc(all, func(what string) bool { return did[what] == 0 }) {
			return
		}
	}
	t.Fatalf("in 30 rounds some operation changed nothing: %v", did)
}
