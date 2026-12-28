package enginetest_test

import (
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestBackendConformance runs the engine's backend suite on SQLite and,
// with WFTEST_PG_DSN set, on Postgres. The store reads the suite's clock
// (sqlstore.WithClock), so the cases that move time run on a fake clock.
func TestBackendConformance(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		backendtest.Suite(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) engine.Backend {
			return e.Open(t, e.Loc(t), sqlstore.WithClock(c)).Backend()
		}})
	})
}

// TestInvariants runs the engine's randomised invariant test (C14) on
// SQLite and Postgres: several workers, random starts, cancels, signals,
// cap changes and worker stops; no key over its cap, no run lost, no saved
// result changed. WF_INVARIANT_FOR runs it longer.
func TestInvariants(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		backendtest.Invariants(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) engine.Backend {
			return e.Open(t, e.Loc(t), sqlstore.WithClock(c)).Backend()
		}})
	})
}
