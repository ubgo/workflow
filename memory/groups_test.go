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

// The suites again with a group's ends kept apart (journal.GroupTx), the
// path a SQL backend takes (design 6.13).
func onGroupEnds() journaltest.Harness {
	return journaltest.Harness{New: func(*testing.T) journal.InlineStore { return memory.New(memory.WithGroupEnds()).Inline() }}
}

func TestFlowsWithGroupEnds(t *testing.T)    { journaltest.FlowSuite(t, onGroupEnds()) }
func TestJournalWithGroupEnds(t *testing.T)  { journaltest.JournalSuite(t, onGroupEnds()) }
func TestInteractWithGroupEnds(t *testing.T) { journaltest.InteractSuite(t, onGroupEnds()) }

func TestBackendConformanceWithGroupEnds(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		return memory.New(memory.WithClock(c), memory.WithGroupEnds())
	}})
}
