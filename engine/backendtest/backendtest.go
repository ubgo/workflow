// Package backendtest is the conformance suite every engine.Backend passes
// (design 6.11, 13): the journal's rules, claims and leases (stale writes,
// two claimers racing, a stalled pass), the signal race with the wake flag,
// limits under concurrent claims, schedules with several callers, and the
// flows run through the engine on the backend.
//
// A backend's test calls Suite with a Harness:
//
//	func TestConformance(t *testing.T) {
//		backendtest.Suite(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) engine.Backend {
//			return memory.New(memory.WithClock(c))
//		}})
//	}
package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
)

// Harness says how the suite makes and drives a backend.
type Harness struct {
	// New returns an empty backend whose clock is c: every time it measures is
	// c's, how long ago it last wrote a node's time included. A backend whose
	// clock is its database's ignores c; set RealClock then.
	New func(t *testing.T, c clock.Clock) engine.Backend
	// RealClock says the backend reads its own clock: the suite waits real
	// time instead of advancing a fake one, and skips the cases that need to
	// jump hours.
	RealClock bool
	// Parallel runs the cases side by side (go test's -parallel bounds how
	// many): on a real clock most of them only wait. New must then give each
	// case a backend that shares no rows with another.
	Parallel bool
	// Skip names cases this backend does not run, with the reason in the
	// value; an optional ability's cases are skipped on their own.
	Skip map[string]string
}

// start is when every fake clock of the suite starts.
var start = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

// Suite runs every case on backends the harness makes.
func Suite(t *testing.T, h Harness) {
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if why, ok := h.Skip[c.name]; ok {
				t.Skip(why)
			}
			if h.Parallel {
				t.Parallel()
			}
			c.run(t, h)
		})
	}
}

// a case of the suite.
type testCase struct {
	name string
	run  func(t *testing.T, h Harness)
}

// cases are registered by the files of this package, in order.
var cases []testCase

func register(name string, run func(t *testing.T, h Harness)) {
	cases = append(cases, testCase{name: name, run: run})
}

// newBackend makes a backend on a fake clock (or the real one) and returns
// both.
func newBackend(t *testing.T, h Harness) (engine.Backend, clock.Clock) {
	t.Helper()
	var c clock.Clock = clock.Real{}
	if !h.RealClock {
		c = clock.NewFake(start)
	}
	return h.New(t, c), c
}
