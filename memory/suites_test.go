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

// The suite on the wall clock, as a backend with a clock of its own runs it:
// no case needs a clock it can move, or it says so.
func TestBackendConformanceOnTheWallClock(t *testing.T) {
	t.Parallel() // it mostly waits
	backendtest.Suite(t, backendtest.Harness{RealClock: true, Parallel: true, New: func(*testing.T, clock.Clock) backend.Backend { return memory.New() }})
}

// onMemory runs the suites on the journal store a memory Backend wraps.
func onMemory() journaltest.Harness {
	return journaltest.Harness{New: func(*testing.T) journal.InlineStore { return memory.New().Inline() }}
}

func TestFlowsOnBackendStore(t *testing.T)    { journaltest.FlowSuite(t, onMemory()) }
func TestJournalOnBackendStore(t *testing.T)  { journaltest.JournalSuite(t, onMemory()) }
func TestInteractOnBackendStore(t *testing.T) { journaltest.InteractSuite(t, onMemory()) }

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
