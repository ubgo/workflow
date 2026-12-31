package sqltest

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// What a store did last (watched).
const (
	gaveUpWait = "gave up a wait for a lock"
	didCommit  = "committed"
)

// watched is a pool whose stores tell steps of each wait for a lock that the
// database ended, and of each commit.
func (r rig) watched(t *testing.T) (db *sql.DB, steps <-chan string) {
	t.Helper()
	dsn, told := r.dsn, make(chan string, 1000)
	if r.dialect.Name() == "mysql" { // else the driver prepares a query behind the hook's back
		dsn += "&interpolateParams=true"
	}
	db = sql.OpenDB(&hookConnector{r.db.Driver(), dsn, func(query string, do func() error) error {
		err := do()
		switch {
		case err == nil && query == "commit":
			told <- didCommit
		case err != nil && (strings.Contains(err.Error(), "55P03") || strings.Contains(err.Error(), "Error 1205")):
			told <- gaveUpWait
		}
		return err
	}})
	t.Cleanup(func() { db.Close() })
	return db, told
}

// come waits for the next step of a kind of a prune that is not to end before.
func come(t *testing.T, steps <-chan string, step string, done <-chan error) {
	t.Helper()
	late := time.After(20 * time.Second)
	for {
		select {
		case got := <-steps:
			if got == step {
				return
			}
		case err := <-done:
			t.Fatalf("the prune ended before it %s: %v", step, err)
		case <-late:
			t.Fatalf("the prune never %s", step)
		}
	}
}

// A prune handles each run in a transaction of its own. Each of the eight
// here is locked, and let go one after another, so each takes less than the
// write timeout and all of them more: the prune is not ended; and while it
// waits for one, those before are committed and nothing holds them.
// (P2, P4)
func TestPruneIsOneTransactionPerRun(t *testing.T) {
	t.Parallel()
	// The database ends a wait of the store after a second, MySQL within two.
	// A run is let go at the first such end, so eight are over the bound, and
	// one is far enough under it that a slow machine does not take it over.
	const bound, runs = 7 * time.Second, 8
	for name, c := range map[string]struct {
		id   string
		lock func(r rig, id string) string
		ret  recorder.Retention
	}{
		"archived": {"r", rig.lockRun, recorder.Retention{Rule: dropAfterHour.Rule, Archive: archiveNothing}},
		"dropping": {"r", rig.lockRun, dropAfterHour},
		"trimming": {"r", rig.lockRun, trimAfterHour},
		"orphans":  {"ghost", rig.lockCalls, dropAfterHour},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			atOnce(t, func(t *testing.T, r rig) {
				db, steps := r.watched(t)
				s, err := sqlrecorder.New(db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithRetries(0), sqlrecorder.WithWriteTimeout(bound))
				if err != nil {
					t.Fatal(err)
				}
				var ids []string
				var held []*sql.Tx
				for i := range runs {
					id := fmt.Sprintf("%s-%d", c.id, i)
					ids = append(ids, id)
					if name == "orphans" {
						r.call(t, workflow.RunID(id), "a#0", at)
					} else {
						r.ended(t, workflow.RunID(id), at.Add(time.Duration(i))) // pruned in this order
					}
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
				start, done := time.Now(), make(chan error, 1)
				go func() { _, err := s.Prune(context.Background(), pruneAt, c.ret); done <- err }()
				for i, tx := range held {
					come(t, steps, gaveUpWait, done)
					r.prunedUpTo(t, ids, i)
					if err := tx.Commit(); err != nil {
						t.Fatal(err)
					}
					come(t, steps, didCommit, done)
				}
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if took := time.Since(start); took <= bound {
					t.Fatalf("it took %s, which is not over the write timeout and shows nothing", took)
				}
			})
		})
	}
}

// prunedUpTo checks that the calls of the runs before the one at i are gone,
// and those of the others there.
func (r rig) prunedUpTo(t *testing.T, ids []string, i int) {
	t.Helper()
	for n, id := range ids {
		want := 1
		if n < i {
			want = 0
		}
		if err := r.has("calls", "run_id", id, want); err != nil {
			t.Errorf("waiting for %s: %v", ids[i], err)
		}
	}
}
