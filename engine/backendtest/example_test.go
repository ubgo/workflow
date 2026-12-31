package backendtest_test

import (
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/memory"
)

// The test of a backend: here of the one in memory. It gives the backend the
// clock it is handed, so that hours pass at once. This example only compiles,
// since the suite needs the *testing.T of a test.
func ExampleSuite() {
	testConformance := func(t *testing.T) { // your TestConformance
		backendtest.Suite(t, backendtest.Harness{
			New: func(t *testing.T, c clock.Clock) backend.Backend {
				return memory.New(memory.WithClock(c))
			},
		})
	}
	_ = testConformance
}

// A backend whose clock is its server's cannot be handed one: the suite then
// waits real time, and leaves out the cases that need hours. Parallel makes
// that shorter. This example only compiles, as the one of Suite.
func ExampleHarness_realClock() {
	testConformance := func(t *testing.T) {
		backendtest.Suite(t, backendtest.Harness{
			RealClock: true,
			Parallel:  true,
			New:       func(*testing.T, clock.Clock) backend.Backend { return memory.New() },
		})
	}
	_ = testConformance
}
