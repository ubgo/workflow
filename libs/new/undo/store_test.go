package undo_test

import (
	"context"
	"time"

	"github.com/ubgo/workflow/journal"
)

// testStore is the store of these tests. `task test:onsql` builds them with one
// in SQL in its place (sqlstore/enginetest/onsql).
type testStore = *journal.MemoryJournal

func newStore() testStore { return journal.NewMemoryJournal() }

// prune deletes what may go by its age, where the store can prune: this one keeps all.
func prune(testStore) error { return nil }

// cancelRun cancels a run that no worker has, as an operator does.
func cancelRun(ctx context.Context, s testStore, run journal.RunID) error {
	_, err := s.Cancel(ctx, run, time.Now(), false)
	return err
}

// closeStore ends the use of a store: one in SQL holds a file open.
func closeStore(testStore) {}
