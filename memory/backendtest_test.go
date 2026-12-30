package memory_test

import (
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/memory"
)

func TestBackendConformance(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		return memory.New(memory.WithClock(c))
	}})
}

// The suite on the wall clock, as a backend with a clock of its own runs it:
// no case needs a clock it can move, or it says so.
func TestBackendConformanceOnTheWallClock(t *testing.T) {
	t.Parallel() // it mostly waits
	backendtest.Suite(t, backendtest.Harness{RealClock: true, Parallel: true, New: func(*testing.T, clock.Clock) backend.Backend { return memory.New() }})
}
