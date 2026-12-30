package memory

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A final run whose end time is not set is never pruned: a row whose end is
// unknown stays (fail-safe, as admin's prune).
func TestPruneKeepsARunWithNoEndTime(t *testing.T) {
	ctx := context.Background()
	b := New()
	nr := backend.NewRun{ID: journal.NewRunID(), Flow: "pz", Instance: journal.NewInstanceID(), Input: []byte(`{}`), InputFP: "sha256:x", Codec: "json", KeyHash: "sha256", Version: 1}
	if _, err := b.Create(ctx, nr); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	st := b.runs[nr.ID]
	st.Status, st.Ended = journal.RunDone, time.Time{}
	b.mu.Unlock()
	if n, err := b.Prune(ctx, backend.PruneRequest{Before: time.Now().Add(time.Hour), N: 10}); err != nil || n != 0 {
		t.Fatalf("pruned %d (%v): a done run with no end time must stay", n, err)
	}
	b.mu.Lock()
	st.Ended = time.Now().Add(-time.Hour)
	b.mu.Unlock()
	if n, err := b.Prune(ctx, backend.PruneRequest{Before: time.Now().Add(time.Hour), N: 10}); err != nil || n != 1 {
		t.Fatalf("pruned %d (%v) once its end time is set, want 1", n, err)
	}
}
