package sqlstore

import (
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// TestOperatorHeldQueuedRunWakesAtItsDueTime: a queued run an operator holds
// while it waits out a backoff is claimable at the later of the operator's
// lease end and its due time, never at the lease end alone, since a claim
// cannot begin it before its due time.
func TestOperatorHeldQueuedRunWakesAtItsDueTime(t *testing.T) {
	at := time.Unix(1_800_000_000, 0).UTC()
	lease := nanos(at.Add(time.Minute))
	st := &journal.RunState{StateStanding: journal.StateStanding{Operator: true, Status: journal.RunQueued, DueAt: at.Add(time.Hour)}}
	if got := wakeAt(st, &rowMeta{runCols: runCols{leaseUntil: lease}}); got != nanos(st.DueAt) {
		t.Fatalf("wake at %v, want the due time %d", got, nanos(st.DueAt))
	}
	st.DueAt = at
	if got := wakeAt(st, &rowMeta{runCols: runCols{leaseUntil: lease}}); got != lease {
		t.Fatalf("wake at %v, want the lease end %d", got, lease)
	}
	st.DueAt = time.Time{}
	if got := wakeAt(st, &rowMeta{runCols: runCols{leaseUntil: lease}}); got != lease {
		t.Fatalf("wake at %v with no due time, want the lease end %d", got, lease)
	}
}
