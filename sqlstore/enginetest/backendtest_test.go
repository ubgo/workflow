package enginetest_test

import (
	"strings"
	"sync"
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestBackendConformance runs the engine's backend suite on SQLite and,
// with WFTEST_PG_DSN set, on Postgres. The store reads the suite's clock
// (sqlstore.WithClock), so the cases that move time run on a fake clock.
func TestBackendConformance(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		// The cases run side by side, each on tables of its own; at most 10 at
		// once, so they stay under Postgres' default of 100 connections.
		slots := caseSlots{room: make(chan struct{}, 10), stores: map[string]int{}}
		backendtest.Suite(t, backendtest.Harness{Parallel: true, New: func(t *testing.T, c clock.Clock) backend.Backend {
			slots.take(t)
			s := e.Open(t, e.Loc(t), sqlstore.WithClock(c))
			s.DB().SetMaxOpenConns(4)
			return s.Backend()
		}})
	})
}

// caseSlots bounds how many cases have a store open. A case with one open gets
// its next without waiting: cases that each held one and waited for a second
// would wait for each other for ever.
type caseSlots struct {
	room   chan struct{}
	mu     sync.Mutex
	stores map[string]int // open stores by case
}

func (s *caseSlots) take(t *testing.T) {
	name := strings.Join(strings.SplitN(t.Name(), "/", 5)[:4], "/") // test, engine, area, case
	add := func(n int) int {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.stores[name] += n
		return s.stores[name]
	}
	if add(1) == 1 {
		s.room <- struct{}{}
	}
	t.Cleanup(func() {
		if add(-1) == 0 {
			<-s.room
		}
	})
}

// TestInvariants runs the engine's randomised invariant test on
// SQLite and Postgres: several workers, random starts, cancels, signals, resets, resumes,
// pauses, cap changes and worker stops; no key over its cap, no run lost, no saved
// result changed. WF_INVARIANT_FOR runs it longer.
func TestInvariants(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		backendtest.Invariants(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
			return e.Open(t, e.Loc(t), sqlstore.WithClock(c)).Backend()
		}})
	})
}

// neverPaused is a backend without pauses.
type neverPaused struct{ *sqlstore.Backend }

func (neverPaused) Has(c backend.Capability) bool { return c != backend.CapPause }

// TestInvariantsMeetNoDeadlock: without a pause no two writes of those runs wait for
// each other in a circle, which nothing else shows, since a write runs again after it.
// The change of a pause writes the runs it covers in the order of an index, so it may
// meet one with a write to a tree, and is left out.
func TestInvariantsMeetNoDeadlock(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	before := enginetest.Deadlocks()
	backendtest.Invariants(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		return neverPaused{e.Open(t, e.Loc(t), sqlstore.WithClock(c)).Backend()}
	}})
	if n := enginetest.Deadlocks() - before; n != 0 {
		t.Fatalf("%d deadlocks: the writes do not take one lock order", n)
	}
}
