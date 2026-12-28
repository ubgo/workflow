package memory_test

import (
	"testing"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/workflowtest"
)

// onMemory runs the suites on the journal store a memory Backend wraps.
func onMemory() workflowtest.Harness {
	return workflowtest.Harness{New: func(*testing.T) journal.InlineStore { return memory.New().Inline() }}
}

func TestFlowsOnBackendStore(t *testing.T)    { workflowtest.FlowSuite(t, onMemory()) }
func TestJournalOnBackendStore(t *testing.T)  { workflowtest.JournalSuite(t, onMemory()) }
func TestInteractOnBackendStore(t *testing.T) { workflowtest.InteractSuite(t, onMemory()) }

// A story whose pass dies after a reset needs the store to forget the holds
// of the dead process, as the reference store does (seed found 2026-12-28).
func TestInteractForgetsDeadPasses(t *testing.T) {
	t.Setenv(workflowtest.InteractEnv, "") // one story, not a timed search
	t.Setenv(workflowtest.InteractSeedEnv, "13173256687730385024")
	workflowtest.InteractSuite(t, onMemory())
}
