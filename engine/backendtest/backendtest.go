package backendtest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
)

// Harness says how the suite makes and drives a backend.
type Harness struct {
	// New returns an empty backend whose clock is c: every time it measures is
	// c's, how long ago it last wrote a node's time included. The suite moves c
	// past leases, sleeps and days, so a backend that only knows a clock of its
	// own, its database's for example, needs a way to be given one in tests. One
	// that does not read c fails every case at once, and says so.
	New func(t *testing.T, c clock.Clock) backend.Backend
	// Parallel runs the cases side by side (go test's -parallel bounds how
	// many). New must then give each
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

// newBackend makes a backend on a fake clock and returns both.
func newBackend(t *testing.T, h Harness) (backend.Backend, *clock.Fake) {
	t.Helper()
	c := clock.NewFake(start)
	be := h.New(t, c)
	now, err := be.Now(context.Background())
	if err != nil {
		t.Fatalf("now: %v", err)
	}
	if !now.Equal(start) {
		t.Fatalf("the backend's clock says %v, and the one Harness.New was given says %v: a backend under test must read the clock it is given", now, start)
	}
	return be, c
}
