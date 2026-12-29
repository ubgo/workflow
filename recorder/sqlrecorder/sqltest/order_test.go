package sqltest

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
)

// Every write that locks calls of a run without holding its row locks them in
// one order, by their keys' bytes, whatever order the caller or the table has them in and however the
// database's language sorts them, so two never wait for each other. A write
// that waits for the first call ("B#0") does not hold the next ("a#0").
func TestCallsLockInOneOrder(t *testing.T) {
	t.Parallel()
	calls := []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: at},
		{Instance: "i", Attempt: 1, Key: "B#0", Status: journal.StatusDone, At: at}}
	for name, write := range map[string]func(s rig) error{
		"call write": func(s rig) error { return s.PutCalls(context.Background(), "a", calls) },
		"run's first write": func(s rig) error {
			return s.PutRun(context.Background(), recorder.Run{ID: "a", Status: workflow.StatusRunning, At: at})
		},
		"orphan prune": func(s rig) error { _, err := s.Prune(context.Background(), pruneAt, dropAfterHour); return err },
	} {
		t.Run(name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, s rig) {
				ctx := context.Background()
				if err := s.PutCalls(ctx, "a", calls[:1]); err != nil {
					t.Fatal(err)
				}
				if err := s.PutCalls(ctx, "a", calls[1:]); err != nil {
					t.Fatal(err)
				}
				key := func(k string) string {
					return "SELECT ckey FROM " + s.prefix + "calls WHERE run_id = 'a' AND instance = 'i' AND attempt = 1 AND ckey = '" + k + "' FOR UPDATE"
				}
				tx, err := s.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback() }()
				if _, err := tx.Exec(key("B#0")); err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- write(s) }()
				select {
				case err := <-done:
					t.Fatalf("it did not wait for the call (%v)", err)
				case <-time.After(400 * time.Millisecond):
				}
				if _, err := tx.Exec(key("a#0") + " NOWAIT"); err != nil {
					t.Errorf("it holds the later call while it waits for the first: %v", err)
				}
				_ = tx.Rollback()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// Every write takes a run's row before its calls. A run's first write that
// waits for another one's row holds no call yet, and an orphan prune, which
// holds calls, waits for no row: else either could wait for a writer that
// has the row and wants the calls.
func TestRunLocksBeforeItsCalls(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		ctx := context.Background()
		s.call(t, "ghost", "a#0", at)
		if err := s.PutRun(ctx, recorder.Run{ID: "model", Status: workflow.StatusRunning, At: at}); err != nil {
			t.Fatal(err)
		}
		tx, err := s.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.Exec(s.addRun("ghost", "model")); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- s.PutRun(ctx, recorder.Run{ID: "ghost", Status: workflow.StatusRunning, At: at}) }()
		select {
		case err := <-done:
			t.Fatalf("the first write did not wait for the other's row (%v)", err)
		case <-time.After(400 * time.Millisecond):
		}
		bound, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if res, err := s.Prune(bound, pruneAt, dropAfterHour); err != nil || res.Orphans != 1 {
			t.Errorf("the orphan prune beside them: %+v %v", res, err)
		}
		_ = tx.Rollback()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

// readCommitted is how the store writes: on MySQL, no lock on a gap.
var readCommitted = &sql.TxOptions{Isolation: sql.LevelReadCommitted}

// An orphan prune that meets a call another write is inserting, while that
// write waits for a call the prune holds, is a deadlock: one of them starts
// again, both end, and the new call is there.
func TestOrphanPruneAndACallWriteDeadlock(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		ctx := context.Background()
		s.call(t, "ghost", "a#0", at)
		s.call(t, "ghost", "b#0", at)
		held, err := s.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = held.Rollback() }()
		if _, err := held.Exec("SELECT ckey FROM " + s.prefix + "calls WHERE run_id = 'ghost' AND instance = 'i' AND attempt = 1 AND ckey = 'b#0' FOR UPDATE"); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 2)
		go func() { _, err := s.Prune(ctx, pruneAt, dropAfterHour); done <- err }()
		time.Sleep(300 * time.Millisecond) // it holds a#0, and waits for b#0
		go func() {                        // inserts Z#0, which sorts before a#0, and waits for that
			done <- s.PutCalls(ctx, "ghost", []recorder.Call{{Instance: "i", Attempt: 1, Key: "Z#0", Status: journal.StatusDone, At: pruneAt},
				{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: pruneAt}})
		}()
		time.Sleep(300 * time.Millisecond)
		_ = held.Rollback()
		if err := errors.Join(<-done, <-done); err != nil {
			t.Fatal(err)
		}
		if err := s.PutRun(ctx, recorder.Run{ID: "ghost", Status: workflow.StatusDone, At: pruneAt}); err != nil {
			t.Fatal(err)
		}
		r, err := s.Run(ctx, "ghost")
		var keys []string
		for _, c := range r.Calls {
			keys = append(keys, c.Key)
		}
		if err != nil || !slices.Contains(keys, "Z#0") || !slices.Contains(keys, "a#0") {
			t.Fatalf("calls %v (%v)", keys, err)
		}
	})
}

// A run whose newer call is being written keeps its older ones, though that
// write has not committed when the prune looks.
func TestOrphanPruneWaitsForACallWrite(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		ctx := context.Background()
		s.call(t, "ghost", "z#0", at)
		held, err := s.db.BeginTx(ctx, readCommitted)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = held.Rollback() }()
		if _, err := held.Exec(strings.Replace(s.addCall("ghost", "n#0", "1"), "'a#0'", "'z#0'", 1)); err != nil {
			t.Fatal(err)
		}
		wrote, pruned := make(chan error, 1), make(chan error, 1)
		go func() { // inserts b#0, then waits for n#0
			wrote <- s.PutCalls(ctx, "ghost", []recorder.Call{{Instance: "i", Attempt: 1, Key: "b#0", Status: journal.StatusDone, At: pruneAt},
				{Instance: "i", Attempt: 1, Key: "n#0", Status: journal.StatusDone, At: pruneAt}})
		}()
		time.Sleep(400 * time.Millisecond)
		go func() { _, err := s.Prune(ctx, pruneAt, dropAfterHour); pruned <- err }()
		time.Sleep(400 * time.Millisecond)
		_ = held.Rollback()
		if err := errors.Join(<-wrote, <-pruned); err != nil {
			t.Fatal(err)
		}
		s.keptGhost(t, recorder.PruneResult{}, 3)
	})
}
