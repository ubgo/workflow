package sqltest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// limits is what an app may give its sessions, all of it other than the
// store's own, and how to read it back.
var limits = map[string]struct{ dsn, read string }{
	"postgres": {"&lock_timeout=77s&idle_in_transaction_session_timeout=78s&statement_timeout=79s&transaction_timeout=80s&default_transaction_isolation=serializable",
		"SELECT CONCAT_WS(' ', current_setting('lock_timeout'), current_setting('idle_in_transaction_session_timeout'), current_setting('statement_timeout'), " +
			"current_setting('transaction_timeout'), current_setting('tcp_user_timeout'), current_setting('transaction_isolation'))"},
	"mysql": {"&lock_wait_timeout=77&innodb_lock_wait_timeout=78&wait_timeout=79&net_read_timeout=80&net_write_timeout=81&max_execution_time=82000&transaction_isolation=%27SERIALIZABLE%27",
		// the last is what the next transaction takes, whatever the session says
		"SELECT CONCAT_WS(' ', @@lock_wait_timeout, @@innodb_lock_wait_timeout, @@wait_timeout, @@net_read_timeout, @@net_write_timeout, @@max_execution_time, " +
			"@@transaction_isolation, (SELECT isolation_level FROM performance_schema.events_transactions_current WHERE thread_id = PS_CURRENT_THREAD_ID()))"},
	"sqlite": {"?_pragma=busy_timeout(7777)", "PRAGMA busy_timeout"},
}

// session reads the settings of the pool's one connection, in a transaction
// begun with none of its own.
func (r rig) session(t *testing.T, db *sql.DB) (v string) {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := tx.QueryRow(limits[r.dialect.Name()].read).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// A connection comes back from every operation with the app's own settings,
// after one that worked and one that failed.
// (P6)
func TestSessionIsGivenBackAsItWas(t *testing.T) {
	t.Parallel()
	for _, op := range operations {
		t.Run(op.name, func(t *testing.T) {
			t.Parallel()
			eachRig(t, func(t *testing.T, r rig) {
				ctx := context.Background()
				op.setup(t, r)
				db, err := sql.Open(r.engine.driver, r.dsn+limits[r.dialect.Name()].dsn)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				s := r.store(t, db, sqlrecorder.WithWriteTimeout(1200*time.Millisecond))
				want := r.session(t, db)
				release := sync.OnceFunc(r.lockTables(t, op))
				defer release()
				short, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
				defer cancel()
				if err := op.run(short, s); (err == nil) != freeReads(r.engine.name, op) {
					t.Errorf("at a held table: %v", err)
				}
				release()
				if got := r.session(t, db); got != want {
					t.Errorf("after a failure %s, want %s", got, want)
				}
				if err := op.run(ctx, r.store(t, db)); err != nil { // with time enough
					t.Fatal(err)
				}
				if got := r.session(t, db); got != want {
					t.Errorf("after it %s, want %s", got, want)
				}
			}, "postgres", "mysql", "sqlite")
		})
	}
}

// Whichever statement of a write is the one that fails, sent or not, the
// pool's next connection has the settings the app gave it last and no
// transaction, or is a new one.
// (P6)
func TestCutAtEachStatement(t *testing.T) {
	own := map[string]string{"postgres": "SET lock_timeout = '%ds'", "mysql": "SET SESSION lock_wait_timeout = %d", "sqlite": "PRAGMA busy_timeout = %d"}
	eachRig(t, func(t *testing.T, r rig) {
		r.ended(t, "a", at)
		cut := func(nth int, sent bool) (hit bool) {
			n := nth + 1 // not yet
			db := sql.OpenDB(&hookConnector{r.db.Driver(), r.dsn + limits[r.dialect.Name()].dsn, func(query string, do func() error) error {
				if query == "row" {
					return do()
				}
				if n++; n != nth {
					return do()
				}
				if hit = true; sent {
					if err := do(); err != nil {
						return err
					}
				}
				return context.Canceled
			}})
			defer db.Close()
			db.SetMaxOpenConns(1)
			s := r.store(t, db, sqlrecorder.WithRetries(0))
			put := func() error {
				return s.PutRun(context.Background(), recorder.RunWrite{Run: recorder.Run{ID: "a", Status: workflow.StatusDone, At: later, Ended: later}})
			}
			fresh := r.session(t, db)
			for limit := 60; limit <= 70; limit += 10 { // a write that works comes after the first
				if _, err := db.Exec(fmt.Sprintf(own[r.dialect.Name()], limit)); err != nil {
					t.Fatal(err)
				}
				if limit == 60 && put() != nil {
					t.Fatal("the write before failed")
				}
			}
			changed := r.session(t, db)
			n = 0
			err := put()
			n = nth + 1
			if got := r.session(t, db); got != changed && got != fresh {
				t.Errorf("cut at statement %d, sent %v (%v): the pool has %s, want %s or %s", nth, sent, err, got, changed, fresh)
			}
			return hit
		}
		for _, sent := range []bool{false, true} {
			nth := 1
			for cut(nth, sent) {
				nth++
			}
			if nth <= 4 {
				t.Errorf("a write has %d statements?", nth-1)
			}
		}
	}, "postgres", "mysql", "sqlite")
}

// What a read returns is what is committed now, also through a connection
// that the app left in a transaction with an older snapshot.
// (P6)
func TestReadsAreFresh(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		r.probe(t, way{app: map[string]string{"mysql": "&autocommit=0"}}, operation{})
		r.own.SetMaxOpenConns(1)
		s := r.store(t, r.own)
		for i := range 3 {
			end := at.Add(time.Duration(i) * time.Minute)
			if err := r.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: end, Ended: end}}); err != nil {
				t.Fatal(err)
			}
			heads, err := s.Heads(ctx, []workflow.RunID{"a"})
			if err != nil || !heads["a"].At.Equal(end) {
				t.Errorf("round %d: heads %v (%v)", i, heads, err)
			}
			if got, err := s.Run(ctx, "a"); err != nil || !got.At.Equal(end) {
				t.Errorf("round %d: run %v (%v)", i, got.At, err)
			}
			if got, err := s.Runs(ctx, recorder.Query{}); err != nil || len(got.Runs) != 1 || !got.Runs[0].At.Equal(end) {
				t.Errorf("round %d: runs %v (%v)", i, got.Runs, err)
			}
			id := "old" + str(int64(i))
			r.exec(t, "INSERT INTO "+r.prefix+"archive (id, flow, ended, body) VALUES ('"+id+"', 'f', 1, '{}')")
			if _, err := s.Archived(ctx, workflow.RunID(id)); err != nil {
				t.Errorf("round %d: archived: %v", i, err)
			}
		}
	}, "postgres", "mysql", "sqlite")
}

// A connection that died in the pool costs no retry; one lost at work does,
// so a write that loses each gives up after its retries.
// (P2)
func TestLostConnections(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		put := func(retries int, hook func(query string, do func() error) error) error {
			db := sql.OpenDB(&hookConnector{r.db.Driver(), r.dsn, hook})
			defer db.Close()
			return r.store(t, db, sqlrecorder.WithRetries(retries)).PutCalls(context.Background(), "a", twoCalls(at))
		}
		dead := 0
		if err := put(0, func(_ string, do func() error) error {
			if dead++; dead <= 3 {
				return driver.ErrBadConn
			}
			return do()
		}); err != nil {
			t.Errorf("after dead ones in the pool: %v", err)
		}
		lost := 0
		if err := put(2, func(query string, do func() error) error {
			if strings.Contains(query, "from "+r.prefix+"calls") {
				lost++
				return driver.ErrBadConn
			}
			return do()
		}); !errors.Is(err, driver.ErrBadConn) || lost != 3 {
			t.Errorf("%d connections lost at work with 2 retries: %v", lost, err)
		}
	}, "postgres", "mysql", "sqlite")
}

// A write locks the rows of its own run and waits for no other's, however
// small the tables: a scan of all of them would.
// (P2)
func TestWritesLeaveOtherRunsAlone(t *testing.T) {
	for _, op := range operations {
		if !aWrite(op) {
			continue
		}
		t.Run(op.name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, r rig) {
				ctx := context.Background()
				for i, id := range []workflow.RunID{"0", "zz"} { // one on each side
					var calls []recorder.Call
					for n := range 10 {
						calls = append(calls, recorder.Call{Instance: "i", Attempt: 1, Key: fmt.Sprintf("k#%d", n), At: pruneAt})
					}
					if err := r.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: id, Flow: "f", Labels: labels, Status: workflow.StatusRunning, At: at.Add(time.Duration(i))}}); err != nil {
						t.Fatal(err)
					}
					if err := r.PutCalls(ctx, id, calls); err != nil {
						t.Fatal(err)
					}
				}
				tx, err := r.db.BeginTx(ctx, readCommitted)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback() }()
				for table, key := range map[string]string{"runs": "id", "calls": "run_id", "labels": "run_id"} {
					if _, err := tx.Exec("SELECT * FROM " + r.prefix + table + " WHERE " + key + " IN ('0', 'zz') FOR UPDATE"); err != nil {
						t.Fatal(err)
					}
				}
				op.setup(t, r)
				start := time.Now()
				if err := op.run(ctx, r.Store); err != nil {
					t.Fatal(err)
				}
				if took := time.Since(start); took > 900*time.Millisecond {
					t.Fatalf("it took %s beside a lock on other runs", took)
				}
			})
		})
	}
}

// A prune whose commit landed though its answer was lost goes on with the
// runs after it.
// (P7)
func TestPruneGoesOnAfterALostAnswer(t *testing.T) {
	for name, ret := range map[string]recorder.Retention{"drop": dropAfterHour, "trim": trimAfterHour, "orphans": dropAfterHour} {
		t.Run(name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, r rig) {
				for _, id := range []string{"a", "b", "c"} {
					if name == "orphans" {
						r.call(t, workflow.RunID(id), "a#0", at)
					} else {
						r.ended(t, workflow.RunID(id), at)
					}
				}
				ret.Batch = 1
				s, heal := r.probe(t, way{line: func(operation) *fault { return &fault{after: change, word: commit, pass: true} }}, operation{})
				if _, err := s.Prune(context.Background(), pruneAt, ret); err != nil || !heal() {
					t.Fatal(err)
				}
				var left int
				if err := r.db.QueryRow("SELECT COUNT(*) FROM " + r.prefix + "calls").Scan(&left); err != nil || left != 0 {
					t.Fatalf("%d calls left (%v)", left, err)
				}
			})
		})
	}
}

// A prune locks the calls of the run it handles and waits for no other's,
// also when that run has most of a small table, which MySQL may choose to read,
// and lock, whole.
// (P2)
func TestPruneOfASmallTableLeavesOthersAlone(t *testing.T) {
	var many []recorder.Call
	for n := range 5 {
		many = append(many, recorder.Call{Instance: "i", Attempt: 1, Key: fmt.Sprintf("k#%d", n), Status: journal.StatusDone, At: at})
	}
	for name, c := range map[string]struct {
		run recorder.Run // no ID: the calls have no run
		ret recorder.Retention
	}{
		"orphans": {recorder.Run{}, dropAfterHour},
		"drop":    {recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: at, Ended: at}, dropAfterHour},
		"trim":    {recorder.Run{ID: "a", Flow: "f", Status: workflow.StatusDone, At: at, Ended: at}, trimAfterHour},
	} {
		t.Run(name, func(t *testing.T) {
			eachRig(t, func(t *testing.T, r rig) {
				ctx := context.Background()
				if c.run.ID != "" {
					if err := r.PutRun(ctx, recorder.RunWrite{Run: c.run}); err != nil {
						t.Fatal(err)
					}
				}
				if err := r.PutCalls(ctx, "a", many); err != nil {
					t.Fatal(err)
				}
				r.call(t, "zz", "k#0", pruneAt)
				tx, err := r.db.BeginTx(ctx, readCommitted)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback() }()
				if _, err := tx.Exec("SELECT * FROM " + r.prefix + "calls WHERE run_id = 'zz' FOR UPDATE"); err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				if _, err := r.Prune(ctx, pruneAt, c.ret); err != nil {
					t.Fatal(err)
				}
				if took := time.Since(start); took > 900*time.Millisecond {
					t.Fatalf("it took %s beside a lock on another run", took)
				}
				if err := r.has("calls", "run_id", "a", 0); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// A connection that would not end its transaction is closed for good, never
// given back to the pool with the transaction and its locks: another
// connection writes the same run at once.
// (P3, P6)
func TestDoubtfulConnectionIsClosed(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		r.ended(t, "a", at)
		refused := 0 // as modernc.org/sqlite below v1.46.1 may
		db := sql.OpenDB(&hookConnector{r.db.Driver(), r.dsn, func(query string, do func() error) error {
			if armed := refused > 0 || strings.Contains(query, "update "); armed && (query == "commit" || query == "rollback") {
				refused++
				return errors.New("not now")
			} else if armed && refused == 0 {
				refused = 1
			}
			return do()
		}})
		defer db.Close()
		s := r.store(t, db, sqlrecorder.WithRetries(0), sqlrecorder.WithWriteTimeout(time.Second))
		next := recorder.RunWrite{Run: recorder.Run{ID: "a", Status: workflow.StatusDone, At: later, Ended: later}}
		if err := s.PutRun(ctx, next); err == nil || refused < 2 {
			t.Fatalf("a commit was refused, and the write returned %v", err)
		}
		if n := db.Stats().OpenConnections; n != 0 {
			t.Errorf("%d connections in the pool", n)
		}
		short, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := r.PutRun(short, next); err != nil {
			t.Fatalf("another connection: %v", err)
		}
	}, everyone...)
}
