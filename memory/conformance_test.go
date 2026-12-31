package memory_test

import (
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/journal/journaltest"
	"github.com/ubgo/workflow/memory"
)

func TestBackendConformance(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		return memory.New(memory.WithClock(c))
	}})
}

// A drained worker's step outlasts its lease on the wall clock.
func TestADrainedStepKeepsItsLease(t *testing.T) {
	t.Parallel() // it mostly waits
	backendtest.TakeBack(t, memory.New())
}

func TestBackendConformanceWithGroupEnds(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		return memory.New(memory.WithClock(c), memory.WithGroupEnds())
	}})
}

// onMemory runs the suites on the journal store a memory Backend wraps.
func onMemory() journaltest.Harness {
	return journaltest.Harness{New: func(*testing.T) journal.InlineStore { return memory.New().Inline() }}
}

// The suites again with a group's ends kept apart (journal.GroupTx), the
// path a SQL backend takes (design 6.13).
func onGroupEnds() journaltest.Harness {
	return journaltest.Harness{New: func(*testing.T) journal.InlineStore { return memory.New(memory.WithGroupEnds()).Inline() }}
}

func TestFlowsOnBackendStore(t *testing.T)    { journaltest.FlowSuite(t, onMemory()) }
func TestJournalOnBackendStore(t *testing.T)  { journaltest.JournalSuite(t, onMemory()) }
func TestInteractOnBackendStore(t *testing.T) { journaltest.InteractSuite(t, onMemory()) }

func TestFlowsWithGroupEnds(t *testing.T)    { journaltest.FlowSuite(t, onGroupEnds()) }
func TestJournalWithGroupEnds(t *testing.T)  { journaltest.JournalSuite(t, onGroupEnds()) }
func TestInteractWithGroupEnds(t *testing.T) { journaltest.InteractSuite(t, onGroupEnds()) }

// A story whose pass dies after a reset needs the store to forget the holds
// of the dead process, as the reference store does (seed found 2026-12-28).
func TestInteractForgetsDeadPasses(t *testing.T) {
	t.Setenv(journaltest.InteractEnv, "") // one story, not a timed search
	t.Setenv(journaltest.InteractSeedEnv, "13173256687730385024")
	journaltest.InteractSuite(t, onMemory())
}

// A refusal offered a reset that was refused as well: it was allowed only with
// the KeepDone of the request before, and did not say so (seed found
// 2026-12-30, in an hour's search).
func TestInteractWayOnThatNeedsKeepDone(t *testing.T) {
	t.Setenv(journaltest.InteractEnv, "1ms")
	t.Setenv(journaltest.InteractSeedEnv, "8869887021806015889")
	journaltest.InteractSuite(t, onMemory())
}

// TestInvariants runs the randomised invariant test (C14) on memory; set
// WF_INVARIANT_FOR to run it longer.
func TestInvariants(t *testing.T) {
	backendtest.Invariants(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		return memory.New(memory.WithClock(c))
	}})
}
