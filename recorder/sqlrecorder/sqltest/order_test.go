package sqltest

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
)

// Every write locks a run's calls in one order, by their keys' bytes,
// whatever order the caller or the table has them in and however the
// database's language sorts them, so two never wait for each other. A write
// that waits for the first call ("B#0") does not hold the next ("a#0").
func TestCallsLockInOneOrder(t *testing.T) {
	calls := []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusDone, At: at},
		{Instance: "i", Attempt: 1, Key: "B#0", Status: journal.StatusDone, At: at}}
	prune := func(ret recorder.Retention) func(s rig) error {
		return func(s rig) error { _, err := s.Prune(context.Background(), pruneAt, ret); return err }
	}
	for name, c := range map[string]struct {
		run   bool // the calls' run has its row
		write func(s rig) error
	}{
		"call write": {false, func(s rig) error { return s.PutCalls(context.Background(), "a", calls) }},
		"run's first write": {false, func(s rig) error {
			return s.PutRun(context.Background(), recorder.Run{ID: "a", Status: workflow.StatusRunning, At: at})
		}},
		"orphan prune":   {false, prune(dropAfterHour)},
		"prune dropping": {true, prune(dropAfterHour)},
		"prune trimming": {true, prune(trimAfterHour)},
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
				if c.run {
					if err := s.PutRun(ctx, recorder.Run{ID: "a", Status: workflow.StatusDone, At: at, Ended: at}); err != nil {
						t.Fatal(err)
					}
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
				go func() { done <- c.write(s) }()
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
