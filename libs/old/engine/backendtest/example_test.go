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
