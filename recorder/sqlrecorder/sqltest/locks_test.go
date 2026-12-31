package sqltest

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// rig is a store with the database and table prefix under it, so a test can
// stand in for another process.
type rig struct {
	*sqlrecorder.Store
	db      *sql.DB
	dialect sqlrecorder.Dialect
	prefix  string
	engine  engine
	dsn     string
	own     *sql.DB // the pool of the store a cell of the matrix looks at
	body    []byte  // the output of a call it holds
	line    *proxy  // what a probe put before the server
}

// eachRig runs fn on a fresh store of every server, or of the engines only
// names; "sqlite" (with a rollback journal) and "sqlite wal" are two of them,
// each on a file of its own.
func eachRig(t *testing.T, fn func(t *testing.T, s rig), only ...string) {
	rigs(t, func(*testing.T) {}, fn, only...)
}

// atOnce is eachRig on every engine at the same time, for a test that mostly
// waits. None has a connection before its turn comes.
func atOnce(t *testing.T, fn func(t *testing.T, s rig), only ...string) {
	rigs(t, (*testing.T).Parallel, fn, only...)
}

func rigs(t *testing.T, first func(t *testing.T), fn func(t *testing.T, s rig), only ...string) {
	on := func(t *testing.T, e engine, db *sql.DB, dsn string) {
		p := tables(t, db)
		s, err := sqlrecorder.New(db, e.dialect, sqlrecorder.WithPrefix(p), sqlrecorder.WithArchiveTable())
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Migrate(context.Background()); err != nil {
			t.Fatal(err)
		}
		fn(t, rig{Store: s, db: db, dialect: e.dialect, prefix: p, engine: e, dsn: dsn})
	}
	for name, dsn := range map[string]string{"sqlite": "", "sqlite wal": "?_pragma=journal_mode(WAL)"} {
		if !slices.Contains(only, name) {
			continue
		}
		t.Run(name, func(t *testing.T) {
			first(t)
			dsn := filepath.Join(t.TempDir(), "history.db") + dsn
			db, err := sql.Open("sqlite", dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { db.Close() })
			on(t, engine{name: name, driver: "sqlite", dialect: sqlrecorder.SQLite}, db, dsn)
		})
	}
	eachDB(t, func(t *testing.T, e engine, db *sql.DB) { first(t); on(t, e, db, os.Getenv(e.env)) }, only...)
}

// while holds a lock in another transaction, runs fn, which must wait for
// it, then runs one more statement in that transaction and commits.
func (s rig) while(t *testing.T, lock string, fn func() error, then string) {
	t.Helper()
	tx, err := s.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(lock); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- fn() }()
	s.blockedBefore(t, done)
	if then != "" {
		if _, err := tx.Exec(then); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// looking is held by the one look that eventually has under way.
var looking sync.Mutex

// eventually asks ok, again and again, until it says yes or within is over,
// and reports whether it did. A server shows who waits for a lock, but sends
// no word when that changes, so it is asked again. Each look is a round trip,
// and there is one at a time, so many tests that look at once do not keep the
// server busy.
func eventually(within time.Duration, ok func() bool) bool {
	look := func() bool {
		looking.Lock()
		defer looking.Unlock()
		return ok()
	}
	for end := time.Now().Add(within); !look(); {
		if time.Now().After(end) {
			return false
		}
	}
	return true
}

// waiting counts the sessions that wait for a lock on the rig's tables, or for
// one of the store's named locks, or behind one that does. A wait for a named
// lock of Postgres shows only when the session carries the rig's prefix as its
// name (hooked, probe).
func (s rig) waiting() (n int, err error) {
	q := "WITH RECURSIVE w AS (SELECT pid FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND (strpos(query, '" + s.prefix + "') > 0 OR application_name = '" + s.prefix + "') UNION " +
		"SELECT a.pid FROM pg_stat_activity a JOIN w ON w.pid = ANY(pg_blocking_pids(a.pid)) WHERE a.wait_event_type = 'Lock') SELECT COUNT(*) FROM w"
	if s.dialect.Name() == "mysql" {
		q = "SELECT COUNT(*) FROM (SELECT thread_id FROM performance_schema.data_locks WHERE lock_status = 'WAITING' AND object_name LIKE '" + s.prefix + "%' UNION " +
			"SELECT owner_thread_id FROM performance_schema.metadata_locks WHERE lock_status = 'PENDING' AND (object_name LIKE '" + s.prefix + "%' OR " +
			"object_name = CONCAT('sqlrecorder:', LEFT(SHA2(CONCAT(DATABASE(), '/" + s.prefix + "'), 256), 40)))) w"
	}
	err = s.db.QueryRow(q).Scan(&n)
	return n, err
}

// waitsOr returns once at least n sessions wait (waiting), or over says that
// there is nothing left to wait for. A nil over never does.
func (s rig) waitsOr(n int, over func() bool) error {
	var got int
	var err error
	if !eventually(10*time.Second, func() bool {
		got, err = s.waiting()
		return err != nil || got >= n || over != nil && over()
	}) {
		return fmt.Errorf("%d sessions wait for a lock, want %d", got, n)
	}
	return err
}

// blocked returns once at least n sessions wait for a lock on the rig's
// tables, or behind one that does.
func (s rig) blocked(t *testing.T, n int) {
	t.Helper()
	if err := s.waitsOr(n, nil); err != nil {
		t.Fatal(err)
	}
}

// blockedBefore is blocked for one session, and fails the test when done
// tells that what should wait ended instead.
func (s rig) blockedBefore(t *testing.T, done <-chan error) {
	t.Helper()
	ended := false
	var with error
	if err := s.waitsOr(1, func() bool {
		select {
		case with = <-done:
			ended = true
		default:
		}
		return ended
	}); err != nil {
		t.Fatal(err)
	}
	if ended {
		t.Fatalf("it did not wait for the lock (%v)", with)
	}
}

// isClosed asks whether c is closed.
func isClosed(c <-chan struct{}) func() bool {
	return func() bool {
		select {
		case <-c:
			return true
		default:
			return false
		}
	}
}

func (s rig) lockRun(id string) string {
	return "SELECT id FROM " + s.prefix + "runs WHERE id = '" + id + "' FOR UPDATE"
}

func (s rig) lockCalls(id string) string {
	return "SELECT run_id FROM " + s.prefix + "calls WHERE run_id = '" + id + "' FOR UPDATE"
}

// addCall is a new call of a run, a copy of the ones it has.
func (s rig) addCall(run, key, seen string) string {
	return "INSERT INTO " + s.prefix + "calls (run_id, instance, attempt, ckey, cid, kind, action, status, child, tries, snoozes, output, " +
		"output_size, output_codec, err_msg, err_code, started, ended, seq, seen) SELECT run_id, instance, attempt, '" + key +
		"', cid, kind, action, status, child, tries, snoozes, output, output_size, output_codec, err_msg, err_code, started, ended, seq, " + seen +
		" FROM " + s.prefix + "calls WHERE run_id = '" + run + "' AND ckey = 'a#0'"
}

// addRun is a new run, a copy of another.
func (s rig) addRun(id, model string) string {
	rest := "flow, rkey, version, instance, generation, attempt, labels, source, status, err_msg, err_code, output, output_size, " +
		"output_codec, input, input_size, input_codec, created, ended, seen, copied, synced, trimmed"
	return "INSERT INTO " + s.prefix + "runs (id, " + rest + ") SELECT '" + id + "', " + rest + " FROM " + s.prefix + "runs WHERE id = '" + model + "'"
}

func (s rig) ended(t *testing.T, id workflow.RunID, end time.Time) {
	t.Helper()
	if err := s.PutRun(context.Background(), recorder.RunWrite{Run: recorder.Run{ID: id, Flow: "f", Status: workflow.StatusDone, At: end, Ended: end}}); err != nil {
		t.Fatal(err)
	}
	s.call(t, id, "a#0", end)
}

func (s rig) call(t *testing.T, id workflow.RunID, key string, seen time.Time) {
	t.Helper()
	if err := s.PutCalls(context.Background(), id, []recorder.Call{{Instance: "i", Attempt: 1, Key: key, Status: journal.StatusDone, At: seen}}); err != nil {
		t.Fatal(err)
	}
}

var (
	dropAfterHour = recorder.Retention{Rule: recorder.Rule{Runs: time.Hour}}
	trimAfterHour = recorder.Retention{Rule: recorder.Rule{Calls: time.Hour}}
	pruneAt       = at.Add(48 * time.Hour)
)

// A call committed while the prune already works on the batch is archived
// with its run, not deleted unread.
// (P7)
func TestArchiveTakesCallsCommittedMeanwhile(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		s.ended(t, "a", at)
		s.ended(t, "b", at.Add(time.Second))
		s.while(t, s.lockRun("b"), func() error {
			_, err := s.Prune(context.Background(), pruneAt, dropAfterHour)
			return err
		}, s.addCall("b", "late#0", "1"))
		r, err := s.Archived(context.Background(), "b")
		if err != nil || len(r.Calls) != 2 {
			t.Fatalf("archived %d calls, want 2 (%v)", len(r.Calls), err)
		}
	})
}

// A run that runs again while the prune waits for its row is kept, by the
// stage that deletes runs and by the one that drops calls.
// (P7)
func TestPruneChecksDueUnderTheLock(t *testing.T) {
	for name, ret := range map[string]recorder.Retention{"drop": dropAfterHour, "trim": trimAfterHour} {
		t.Run(name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, s rig) {
				s.ended(t, "a", at)
				var res recorder.PruneResult
				s.while(t, s.lockRun("a"), func() (err error) {
					res, err = s.Prune(context.Background(), pruneAt, ret)
					return err
				}, "UPDATE "+s.prefix+"runs SET status = 'running', ended = 0 WHERE id = 'a'")
				r, err := s.Run(context.Background(), "a")
				if err != nil || len(r.Calls) != 1 || r.Trimmed || res != (recorder.PruneResult{}) {
					t.Fatalf("result %+v, run %+v, %v", res, r, err)
				}
			})
		})
	}
}

// The calls a copy refreshes, or adds, while an orphan prune waits for them
// are kept, though their run row is not there yet.
// (P7)
func TestOrphanPruneChecksAgeUnderTheLock(t *testing.T) {
	fresh := pruneAt.UnixNano()
	for name, then := range map[string]func(s rig) string{
		"refreshed": func(s rig) string {
			return "UPDATE " + s.prefix + "calls SET seen = " + str(fresh) + " WHERE run_id = 'ghost'"
		},
		"added": func(s rig) string { return s.addCall("ghost", "b#0", str(fresh)) },
	} {
		t.Run(name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, s rig) {
				s.call(t, "ghost", "a#0", at)
				var res recorder.PruneResult
				s.while(t, s.lockCalls("ghost"), func() (err error) {
					res, err = s.Prune(context.Background(), pruneAt, dropAfterHour)
					return err
				}, then(s))
				s.keptGhost(t, res, map[string]int{"refreshed": 1, "added": 2}[name])
			})
		})
	}
}

func (s rig) keptGhost(t *testing.T, res recorder.PruneResult, calls int) {
	t.Helper()
	if err := s.PutRun(context.Background(), recorder.RunWrite{Run: recorder.Run{ID: "ghost", Status: workflow.StatusDone, At: pruneAt}}); err != nil {
		t.Fatal(err)
	}
	if r, err := s.Run(context.Background(), "ghost"); err != nil || len(r.Calls) != calls || res.Orphans != 0 {
		t.Fatalf("result %+v, %d calls left, want %d (%v)", res, len(r.Calls), calls, err)
	}
}

// A run row that lands while an orphan prune waits for its calls keeps them.
// (P7)
func TestOrphanPruneSeesTheRunLand(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		s.call(t, "ghost", "a#0", at)
		if err := s.PutRun(context.Background(), recorder.RunWrite{Run: recorder.Run{ID: "model", Status: workflow.StatusRunning, At: at}}); err != nil {
			t.Fatal(err)
		}
		var res recorder.PruneResult
		s.while(t, s.lockCalls("ghost"), func() (err error) {
			res, err = s.Prune(context.Background(), pruneAt, dropAfterHour)
			return err
		}, s.addRun("ghost", "model"))
		s.keptGhost(t, res, 1)
	})
}

// A run's first row waits for an orphan prune that holds its calls, so the
// prune cannot miss it.
// (P7)
func TestFirstRunWriteWaitsForItsCalls(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		s.call(t, "ghost", "a#0", at)
		s.while(t, s.lockCalls("ghost"), func() error {
			return s.PutRun(context.Background(), recorder.RunWrite{Run: recorder.Run{ID: "ghost", Status: workflow.StatusRunning, At: at}})
		}, "")
	})
}

// A call write waits for whoever holds its run row, so a prune never deletes
// a call it did not read.
// (P7)
func TestCallWriteWaitsForItsRun(t *testing.T) {
	eachRig(t, func(t *testing.T, s rig) {
		s.ended(t, "a", at)
		s.while(t, s.lockRun("a"), func() error {
			return s.PutCalls(context.Background(), "a", []recorder.Call{{Instance: "i", Attempt: 1, Key: "b#0", At: at}})
		}, "")
	})
}
