package sqltest

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// A connection comes back from every operation with the app's own settings,
// after one that worked and one that failed.
func TestSessionIsGivenBackAsItWas(t *testing.T) {
	app := map[string][2]string{ // what the app sets, and how to read it
		"postgres": {"SET lock_timeout = '77s'; SET idle_in_transaction_session_timeout = '78s'; SET default_transaction_isolation = 'serializable'",
			"SELECT current_setting('lock_timeout') || current_setting('idle_in_transaction_session_timeout') || current_setting('transaction_isolation')"},
		"mysql": {"SET SESSION lock_wait_timeout = 77, SESSION innodb_lock_wait_timeout = 78, SESSION wait_timeout = 79, SESSION transaction_isolation = 'SERIALIZABLE'",
			"SELECT CONCAT_WS(' ', @@lock_wait_timeout, @@innodb_lock_wait_timeout, @@wait_timeout, @@transaction_isolation)"},
		"sqlite": {"PRAGMA busy_timeout = 7777", "PRAGMA busy_timeout"},
	}
	for _, op := range operations {
		t.Run(op.name, func(t *testing.T) {
			t.Parallel()
			eachRig(t, func(t *testing.T, r rig) {
				ctx := context.Background()
				op.setup(t, r)
				db, err := sql.Open(r.engine.driver, r.dsn)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				db.SetMaxOpenConns(1)
				s, err := sqlrecorder.New(db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithArchiveTable(), sqlrecorder.WithWriteTimeout(1200*time.Millisecond))
				if err != nil {
					t.Fatal(err)
				}
				read := func() (v string) {
					if err := db.QueryRow(app[r.dialect.Name()][1]).Scan(&v); err != nil {
						t.Fatal(err)
					}
					return v
				}
				if _, err := db.Exec(app[r.dialect.Name()][0]); err != nil {
					t.Fatal(err)
				}
				want := read()
				release := r.lockTables(t, op)
				short, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
				defer cancel()
				if err := op.run(short, s); err == nil {
					t.Error("it passed a held table")
				}
				release()
				if got := read(); got != want && r.dialect.Name() == "sqlite" { // a server's session may have been closed: then it has none
					t.Errorf("after a failure %s, want %s", got, want)
				}
				if _, err := db.Exec(app[r.dialect.Name()][0]); err != nil {
					t.Fatal(err)
				}
				if err := op.run(ctx, s); err != nil {
					t.Fatal(err)
				}
				if got := read(); got != want {
					t.Errorf("after it %s, want %s", got, want)
				}
			}, "postgres", "mysql", "sqlite")
		})
	}
}

// A write locks the rows of its own run and waits for no other's, however
// small the tables: a scan of all of them would.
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
					if err := r.PutRun(ctx, recorder.Run{ID: id, Flow: "f", Labels: labels, Status: workflow.StatusRunning, At: at.Add(time.Duration(i))}); err != nil {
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
				s, heal := r.probe(t, way{line: &fault{after: change, word: commit, pass: true}})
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
					if err := r.PutRun(ctx, c.run); err != nil {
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

// deafConnector opens connections of a driver that refuse to end a
// transaction, and leave it open, as one below v1.46.1 of
// modernc.org/sqlite may.
type deafConnector struct {
	drv     driver.Driver
	dsn     string
	refused atomic.Int64
}

func (c *deafConnector) Connect(context.Context) (driver.Conn, error) {
	in, err := c.drv.Open(c.dsn)
	return &deafConn{in, c}, err
}

func (c *deafConnector) Driver() driver.Driver { return c.drv }

type deafConn struct {
	driver.Conn
	c *deafConnector
}

func (c *deafConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if query == "COMMIT" || query == "ROLLBACK" {
		c.c.refused.Add(1)
		return nil, errors.New("not now")
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

func (c *deafConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

// A connection that would not end its transaction is closed for good, never
// given back to the pool with the transaction and its locks: another
// connection writes the same run at once.
func TestDoubtfulConnectionIsClosed(t *testing.T) {
	eachRig(t, func(t *testing.T, r rig) {
		ctx := context.Background()
		r.ended(t, "a", at)
		c := &deafConnector{drv: r.db.Driver(), dsn: r.dsn}
		db := sql.OpenDB(c)
		defer db.Close()
		s, err := sqlrecorder.New(db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithRetries(0), sqlrecorder.WithWriteTimeout(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		next := recorder.Run{ID: "a", Status: workflow.StatusDone, At: later, Ended: later}
		if err := s.PutRun(ctx, next); err == nil || c.refused.Load() == 0 {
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
