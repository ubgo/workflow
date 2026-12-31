package recorder

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// created ranks with queued, the rank of every live status, and below a
// stopped and an ended one: the rank, not the clock, decides those.
func TestCreatedRank(t *testing.T) {
	if rank(journal.RunCreated) != rank(workflow.StatusQueued) || rank(journal.RunCreated) != rank(workflow.StatusRunning) {
		t.Fatalf("created %d, queued %d, running %d", rank(journal.RunCreated), rank(workflow.StatusQueued), rank(workflow.StatusRunning))
	}
	for _, s := range []workflow.RunStatus{workflow.StatusFailed, workflow.StatusChanged, workflow.StatusDone, workflow.StatusCancelled} {
		if rank(journal.RunCreated) >= rank(s) {
			t.Fatalf("created ranks %d, %s %d", rank(journal.RunCreated), s, rank(s))
		}
	}
}

// created ranks with queued: between two notices of these, the clock
// decides; a stopped status stays ahead of created.
func TestCreatedRanksWithQueued(t *testing.T) {
	at := func(s workflow.RunStatus, d time.Duration) Run {
		return Run{Status: s, At: time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC).Add(d)}
	}
	if !ahead(RunWrite{Run: at(journal.RunCreated, time.Second)}, at(journal.RunQueued, 0)) {
		t.Fatal("a later created notice did not land over queued")
	}
	if ahead(RunWrite{Run: at(journal.RunCreated, 0)}, at(journal.RunQueued, time.Second)) {
		t.Fatal("an earlier created notice landed over queued")
	}
	if !ahead(RunWrite{Run: at(journal.RunQueued, time.Second)}, at(journal.RunCreated, 0)) {
		t.Fatal("a later queued notice did not land over created")
	}
	if ahead(RunWrite{Run: at(journal.RunCreated, time.Hour)}, at(journal.RunFailed, 0)) {
		t.Fatal("created landed over failed")
	}
}
