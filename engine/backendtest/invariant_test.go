package backendtest_test

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/memory"
)

// TestTheInvariantSearchClosesItsBackends: a round of the invariant test closes
// what it opened before the next one opens its own. The usual three seconds are
// one round, so only the hour's search saw pools pile up.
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
	backendtest.InvariantRounds(t, h, 1, time.Second, 100*time.Millisecond)
	if made < 2 {
		t.Fatalf("%d rounds, too few to show anything", made)
	}
}
