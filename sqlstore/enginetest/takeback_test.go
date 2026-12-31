package enginetest_test

import (
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// A drained worker's step outlasts its lease on the database's clock: it is
// renewed until the step ends, and the engine is then taken back (part of the
// suite too, there on a fake clock).
func TestADrainedStepKeepsItsLease(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		backendtest.TakeBack(t, backendtest.Harness{RealClock: true, New: func(t *testing.T, _ clock.Clock) backend.Backend {
			return e.Open(t, e.Loc(t)).Backend()
		}})
	})
}
