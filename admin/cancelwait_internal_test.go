package admin

import (
	"testing"

	"github.com/ubgo/workflow/journal"
)

// A cancel waits for functions that run, never for a child, and never for a
// call that is over or between two tries.
func TestInFlight(t *testing.T) {
	for _, c := range []struct {
		kind   journal.Kind
		status journal.Status
		want   bool
	}{
		{journal.KindDo, journal.StatusRunning, true},
		{journal.KindRun, journal.StatusRunning, true},
		{journal.KindCall, journal.StatusRunning, false},
		{journal.KindSpawn, journal.StatusRunning, false},
		{journal.KindDo, journal.StatusRetry, false},
		{journal.KindRun, journal.StatusDone, false},
	} {
		if got := inFlight(journal.Record{Kind: c.kind, Status: c.status}); got != c.want {
			t.Errorf("a %s that is %s: %v, want %v", c.kind, c.status, got, c.want)
		}
	}
}
