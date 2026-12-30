package sqltest

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A prune handles each run in a transaction of its own. Each of the three
// here is locked, and let go one after another, so each takes less than the
// write timeout and all of them more: the prune is not ended; and while it
// waits for one, those before are committed and nothing holds them.
// (P2, P4)
func TestPruneIsOneTransactionPerRun(t *testing.T) {
	t.Parallel()
	// Three steps are over the bound, and one is far enough under it that a
	// slow machine does not take it over.
	const bound, step = 5 * time.Second, 2 * time.Second
	for name, c := range map[string]struct {
		ids  []string
		lock func(r rig, id string) string
		ret  recorder.Retention
	}{
		"archived": {[]string{"a", "b", "c"}, rig.lockRun, recorder.Retention{Rule: dropAfterHour.Rule, Archive: archiveNothing}},
		"dropping": {[]string{"a", "b", "c"}, rig.lockRun, dropAfterHour},
		"trimming": {[]string{"a", "b", "c"}, rig.lockRun, trimAfterHour},
		"orphans":  {[]string{"ghost-a", "ghost-b", "ghost-c"}, rig.lockCalls, dropAfterHour},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			eachRig(t, func(t *testing.T, r rig) {
				s, err := sqlrecorder.New(r.db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithRetries(0), sqlrecorder.WithWriteTimeout(bound))
				if err != nil {
					t.Fatal(err)
				}
				var held []*sql.Tx
				for i, id := range c.ids {
					if name == "orphans" {
						r.call(t, workflow.RunID(id), "a#0", at)
					} else {
						r.ended(t, workflow.RunID(id), at.Add(time.Duration(i))) // pruned in this order
					}
				}
				for _, id := range c.ids {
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
				go func() { _, err := s.Prune(context.Background(), pruneAt, c.ret); done <- err }()
				for i, tx := range held {
					time.Sleep(step) // the time itself is tested: three such waits are more than one write timeout
					for n, id := range c.ids {
						want := 1
						if n < i {
							want = 0
						}
						if err := r.has("calls", "run_id", id, want); err != nil {
							t.Errorf("waiting for %s: %v", c.ids[i], err)
						}
					}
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
