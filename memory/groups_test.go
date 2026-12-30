package memory_test

import (
	"testing"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/backendtest"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/workflowtest"
)

// The suites again with a group's ends kept apart (journal.GroupTx), the
// path a SQL backend takes (design 6.13).
func onGroupEnds() workflowtest.Harness {
	return workflowtest.Harness{New: func(*testing.T) journal.InlineStore { return memory.New(memory.WithGroupEnds()).Inline() }}
}

func TestFlowsWithGroupEnds(t *testing.T)    { workflowtest.FlowSuite(t, onGroupEnds()) }
func TestJournalWithGroupEnds(t *testing.T)  { workflowtest.JournalSuite(t, onGroupEnds()) }
func TestInteractWithGroupEnds(t *testing.T) { workflowtest.InteractSuite(t, onGroupEnds()) }

func TestBackendConformanceWithGroupEnds(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		return memory.New(memory.WithClock(c), memory.WithGroupEnds())
	}})
}
