package enginetest_test

import (
	"strings"
	"sync"
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/journal"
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
		var inline sync.Map // the store of each backend
		backendtest.Suite(t, backendtest.Harness{Parallel: true, New: func(t *testing.T, c clock.Clock) backend.Backend {
			slots.take(t)
			s := e.Open(t, e.Loc(t), sqlstore.WithClock(c))
			s.DB().SetMaxOpenConns(4)
			be := s.Backend()
			inline.Store(be, s)
			return be
		}, Inline: func(be backend.Backend) journal.InlineStore {
			s, _ := inline.Load(be)
			return s.(*sqlstore.Store)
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

// TestInvariants runs the engine's randomised invariant test on SQLite and Postgres:
// several workers, random starts, cancels, signals, resets, resumes, pauses, cap changes
// and worker stops; no key over its cap, no run lost, no saved result changed.
// WF_INVARIANT_FOR runs it longer.
//
// No two writes wait for each other in a circle meanwhile. Nothing else shows one that
// does, since a write runs again after it.
func TestInvariants(t *testing.T) {
	before := enginetest.Deadlocks()
	t.Cleanup(func() {
		if n := enginetest.Deadlocks() - before; n != 0 {
			t.Errorf("%d deadlocks: the writes do not take one lock order", n)
		}
	})
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		backendtest.Invariants(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
			return e.Open(t, e.Loc(t), sqlstore.WithClock(c)).Backend()
		}})
	})
}
