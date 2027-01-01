package memory_test

import (
	"slices"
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
	}, Inline: inlineOf})
}

// inlineOf is the store for RunInline over a memory backend.
func inlineOf(be backend.Backend) journal.InlineStore { return be.(*memory.Backend).Inline() }

// A drained worker's step outlasts its lease on the wall clock.
func TestADrainedStepKeepsItsLease(t *testing.T) {
	t.Parallel() // it mostly waits
	backendtest.TakeBack(t, memory.New())
}

func TestBackendConformanceWithGroupEnds(t *testing.T) {
	backendtest.Suite(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		return memory.New(memory.WithClock(c), memory.WithGroupEnds())
	}, Inline: inlineOf})
}

// A caller that changes the list of features changes its own.
func TestFeaturesAreTheCallersOwn(t *testing.T) {
	want := journal.Features{journal.Schedules, journal.ScheduleZones, journal.InstantWake, journal.RunHistory}
	memory.Features()[0] = journal.Durable
	memory.New().Features()[1] = journal.Durable
	for name, got := range map[string]journal.Features{"Features": memory.Features(), "Backend.Features": memory.New().Features()} {
		if !slices.Equal(got, want) {
			t.Errorf("%s: %s, want %s", name, got, want)
		}
	}
}

// onMemory runs the suites on the journal store a memory Backend wraps.
func onMemory() journaltest.Harness {
	return journaltest.Harness{New: func(*testing.T) journal.InlineStore { return memory.New().Inline() }}
}

// The suites again with a group's ends kept apart (journal.GroupTx), the
// path a SQL backend takes.
func onGroupEnds() journaltest.Harness {
	return journaltest.Harness{New: func(*testing.T) journal.InlineStore { return memory.New(memory.WithGroupEnds()).Inline() }}
}

func TestFlowsOnBackendStore(t *testing.T)    { journaltest.FlowSuite(t, onMemory()) }
func TestJournalOnBackendStore(t *testing.T)  { journaltest.JournalSuite(t, onMemory()) }
func TestInteractOnBackendStore(t *testing.T) { journaltest.InteractSuite(t, onMemory()) }

func TestFlowsWithGroupEnds(t *testing.T)    { journaltest.FlowSuite(t, onGroupEnds()) }
func TestJournalWithGroupEnds(t *testing.T)  { journaltest.JournalSuite(t, onGroupEnds()) }
func TestInteractWithGroupEnds(t *testing.T) { journaltest.InteractSuite(t, onGroupEnds()) }

// TestInvariants runs the randomised invariant test on memory; set
// WF_INVARIANT_FOR to run it longer.
func TestInvariants(t *testing.T) {
	backendtest.Invariants(t, backendtest.Harness{New: func(t *testing.T, c clock.Clock) backend.Backend {
		return memory.New(memory.WithClock(c))
	}})
}
