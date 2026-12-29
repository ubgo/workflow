package recorder

import (
	"testing"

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
