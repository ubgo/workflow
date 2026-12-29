package sqltest

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A long write that goes on is not ended: the timeout counts from its last
// step. Each of the three rows it writes is locked, and let go one after
// another, so every step takes less than the timeout and the whole more.
func TestWriteTimeoutCountsFromProgress(t *testing.T) {
	const bound, step = 1500 * time.Millisecond, 800 * time.Millisecond
	ids := []string{"a", "b", "c"}
	prune := func(ret recorder.Retention) func(s *sqlrecorder.Store) error {
		return func(s *sqlrecorder.Store) error {
			_, err := s.Prune(context.Background(), pruneAt, ret)
			return err
		}
	}
	for name, c := range map[string]struct {
		lock  func(r rig, id string) string
		write func(s *sqlrecorder.Store) error
	}{
		"dropping": {rig.lockRun, prune(dropAfterHour)},
		"trimming": {rig.lockRun, prune(trimAfterHour)},
		"orphans":  {func(r rig, id string) string { return r.lockCalls("ghost-" + id) }, prune(dropAfterHour)},
		"calls": {func(r rig, id string) string {
			return "SELECT ckey FROM " + r.prefix + "calls WHERE run_id = 'ghost' AND instance = 'i' AND attempt = 1 AND ckey = '" + id + "#0' FOR UPDATE"
		}, func(s *sqlrecorder.Store) error {
			var calls []recorder.Call
			for _, id := range ids {
				calls = append(calls, recorder.Call{Instance: "i", Attempt: 1, Key: id + "#0", Status: journal.StatusDone, At: at})
			}
			return s.PutCalls(context.Background(), "ghost", calls)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, r rig) {
				s, err := sqlrecorder.New(r.db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithRetries(0), sqlrecorder.WithWriteTimeout(bound))
				if err != nil {
					t.Fatal(err)
				}
				var held []*sql.Tx
				for i, id := range ids {
					r.ended(t, workflow.RunID(id), at.Add(time.Duration(i))) // pruned in this order
					r.call(t, "ghost", id+"#0", at)
					r.call(t, workflow.RunID("ghost-"+id), "a#0", at)
				}
				for _, id := range ids {
					tx, err := r.db.Begin()
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = tx.Rollback() }()
					if _, err := tx.Exec(c.lock(r, id)); err != nil {
						t.Fatal(err)
					}
					held = append(held, tx)
				}
				done := make(chan error, 1)
				go func() { done <- c.write(s) }()
				for _, tx := range held {
					time.Sleep(step)
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}
