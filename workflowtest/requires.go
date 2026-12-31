package workflowtest

import (
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// TB is the part of *testing.T these helpers use.
type TB interface {
	// Helper marks the caller as a helper, whose line a failure does not name.
	Helper()
	// Logf writes a line that is shown when the test fails.
	Logf(format string, args ...any)
	// Errorf fails the test and goes on.
	Errorf(format string, args ...any)
	// Fatalf fails the test and ends it.
	Fatalf(format string, args ...any)
}

// Requires fails a test when a flow or schedule needs something the
// production host lacks, so the mismatch shows in CI and not at a deploy:
//
//	workflowtest.Requires(t, eng.Features(), Checkout, Expense, Nightly)
//
// Each def is a workflow.Definition or a workflow.ScheduleDef. A flow needs
// nothing beyond the contract, which every host has whole; one that Define
// refused fails here too.
func Requires(t TB, host journal.Features, defs ...any) {
	t.Helper()
	for _, d := range defs {
		switch d := d.(type) {
		case workflow.ScheduleDef:
			name := "schedule " + d.Name + " of flow " + d.Flow
			if err := d.Err(); err != nil {
				t.Errorf("%s: %v", name, err)
			}
			if !host.Has(journal.Schedules) {
				t.Errorf("%s needs %q, and the host has only: %s", name, journal.Schedules, host)
			}
			if d.Spec.Loc != nil && d.Spec.Loc != time.UTC && !host.Has(journal.ScheduleZones) {
				t.Errorf("%s is in %s and needs %q, and the host has only: %s", name, d.Spec.Loc, journal.ScheduleZones, host)
			}
		case workflow.Definition:
			if err := d.Err(); err != nil {
				t.Errorf("flow %s: %v", d.Name(), err)
			}
		default:
			t.Fatalf("Requires takes flows and schedules, not a %T", d)
		}
	}
}
