package sqltest

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sync"
	"testing"
	"time"

	"modernc.org/sqlite"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

const (
	bound = 2 * time.Second         // the write timeout, and a Migrate's ctx
	slack = 1500 * time.Millisecond // what a call may take past its bound
	gone  = 3 * time.Second         // when no session of the store holds or waits any more: a lock wait of a second, which MySQL looks at once a second
)

var (
	servers  = []string{"postgres", "mysql"}
	everyone = []string{"postgres", "mysql", "sqlite", "sqlite wal"}

	// change is the first statement of an operation that changes something
	change = regexp.MustCompile(`insert into |delete (t )?from |update t|alter table |create (table|index) `)
	commit = regexp.MustCompile(`(?i)commit`)
)

// way is one way an operation is held up or cut short.
type way struct {
	name    string
	engines []string
	applies func(op operation) bool
	hold    func(t *testing.T, r rig, op operation) (release func()) // it goes on while the operation runs
	passes  func(engine string, op operation) bool                   // it does not hold the operation up
	cancel  bool                                                     // the caller gives up early
	line    *fault                                                   // what breaks the connection
}

func always(operation) bool        { return true }
func never(string, operation) bool { return false }
func onTables(op operation) bool   { return !op.fresh }
func aWrite(op operation) bool     { return !op.fresh && !op.ddl }

var ways = []way{
	{name: "row lock", engines: servers, applies: onTables, passes: never,
		hold: func(t *testing.T, r rig, op operation) func() { return r.lockRows(t, op) }},
	{name: "table lock", engines: everyone, applies: always, passes: never,
		hold: func(t *testing.T, r rig, op operation) func() { return r.lockTables(t, op) }},
	{name: "long reader", engines: everyone, applies: onTables, passes: func(engine string, op operation) bool {
		// a commit in a rollback journal waits for readers, one in a WAL never does
		return engine == "sqlite wal" || engine != "sqlite" && aWrite(op)
	},
		hold: func(t *testing.T, r rig, _ operation) func() { return r.read(t) }},
	{name: "behind a waiting ALTER", engines: servers, applies: aWrite, passes: never, hold: waitingAlter},
	{name: "cancelled at a lock", engines: everyone, applies: always, passes: never, cancel: true,
		hold: func(t *testing.T, r rig, op operation) func() { return r.lockTables(t, op) }},
	{name: "cancelled at a row", engines: servers, applies: onTables, passes: never, cancel: true,
		hold: func(t *testing.T, r rig, op operation) func() { return r.lockRows(t, op) }},
	{name: "cut at a statement", engines: everyone, applies: always, line: &fault{word: change}},
	{name: "cut at the commit", engines: everyone, applies: always, line: &fault{after: change, word: commit}},
	{name: "cut after the commit", engines: everyone, applies: always, line: &fault{after: change, word: commit, pass: true}},
	{name: "silent at a statement", engines: servers, applies: always, line: &fault{word: change, silent: true}},
	{name: "silent at the commit", engines: servers, applies: always, line: &fault{after: change, word: commit, silent: true}},
	{name: "silent after the commit", engines: servers, applies: always, line: &fault{after: change, word: commit, silent: true, pass: true}},
}

// waitingAlter is another program's ALTER of runs, behind a long reader.
func waitingAlter(t *testing.T, r rig, _ operation) func() {
	end := r.read(t)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _, err := r.db.ExecContext(ctx, "ALTER TABLE "+r.prefix+"runs ADD COLUMN zz INT"); done <- err }()
	time.Sleep(200 * time.Millisecond)
	return func() {
		end()
		if err := <-done; err != nil {
			t.Error(err)
		}
		cancel()
	}
}

// TestMain lets many cells of the matrix run at once: they mostly wait.
func TestMain(m *testing.M) {
	flag.Parse()
	_ = flag.Set("test.parallel", "24")
	os.Exit(m.Run())
}

// Every operation, held up or cut short every way, on every engine: the call
// returns within its bound; soon after no session of the store holds or
// waits for a lock; the operation then works on the same pool; and what it
// wrote is there once.
func TestMatrix(t *testing.T) {
	for _, w := range ways {
		t.Run(w.name, func(t *testing.T) {
			for _, op := range operations {
				if !w.applies(op) {
					continue
				}
				t.Run(op.name, func(t *testing.T) {
					t.Parallel()
					eachRig(t, func(t *testing.T, r rig) {
						t.Parallel()
						cell(t, r, w, op)
					}, w.engines...)
				})
			}
		})
	}
}

func cell(t *testing.T, r rig, w way, op operation) {
	op.setup(t, r)
	s, heal := r.probe(t, w)
	release := func() {}
	if w.hold != nil {
		release = w.hold(t, r, op)
	}
	release = sync.OnceFunc(release)
	defer release()

	ctx, limit := context.Background(), bound
	if op.sites[0] == "migrate" { // its bound is its ctx
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, bound)
		defer cancel()
	}
	if w.cancel {
		const early = 500 * time.Millisecond
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, early)
		defer cancel()
		if !op.stays {
			limit = early
		}
	}
	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- op.run(ctx, s) }()
	var err error
	select {
	case err = <-done:
	case <-time.After(limit + slack):
		t.Fatalf("it still runs %s after its bound", slack)
	}
	t.Logf("%s: %v", time.Since(start).Round(time.Millisecond), err)
	if w.hold != nil {
		if held := !w.passes(r.engine.name, op); held != errors.Is(err, context.DeadlineExceeded) || !held && err != nil {
			t.Errorf("held up: %v, but it returned %v", held, err)
		}
	} else if !heal() {
		t.Fatal("the line never broke")
	}
	r.nobodyLeft(t)

	release()
	if err := op.run(context.Background(), s); err != nil {
		t.Fatalf("again, on the same pool: %v", err)
	}
	if err := op.check(r); err != nil {
		t.Fatal(err)
	}
	if err := s.PutRun(context.Background(), recorder.Run{ID: "next", Flow: "f", Status: workflow.StatusRunning, At: at}); err != nil {
		t.Fatal(err)
	}
	r.exec(t, "DELETE FROM "+r.prefix+"runs WHERE id = 'next'") // from another session: nothing is locked
}

// probe is a second store on the rig's tables, whose sessions carry the
// rig's prefix as their name, over w's line. heal mends the line and reports
// whether it had broken.
func (r rig) probe(t *testing.T, w way) (s *sqlrecorder.Store, heal func() bool) {
	t.Helper()
	heal = func() bool { return true }
	var db *sql.DB
	dsn := r.dsn
	switch r.dialect.Name() {
	case "postgres":
		dsn += "&application_name=" + r.prefix
	case "mysql":
		dsn += "&connectionAttributes=probe:" + r.prefix
	}
	switch {
	case w.line == nil:
		var err error
		if db, err = sql.Open(r.engine.driver, dsn); err != nil {
			t.Fatal(err)
		}
	case r.dialect.Name() == "sqlite": // no line: the driver answers with an error
		c := &lateConnector{Drv: &sqlite.Driver{}, DSN: dsn, Word: w.line.word, After: w.line.after, Never: !w.line.pass}
		db, heal = sql.OpenDB(c), c.Hit
	default:
		p := newProxy(t, r.engine, dsn, *w.line)
		var err error
		if db, err = sql.Open(p.driver, p.dsn); err != nil {
			t.Fatal(err)
		}
		heal = func() bool { p.heal(); return p.fired.Load() }
	}
	t.Cleanup(func() { db.Close() })
	s, err := sqlrecorder.New(db, r.dialect, sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithArchiveTable(), sqlrecorder.WithWriteTimeout(bound))
	if err != nil {
		t.Fatal(err)
	}
	return s, heal
}

// nobodyLeft waits until no session of the probe is in a transaction, runs a
// statement, or holds or waits for a lock.
func (r rig) nobodyLeft(t *testing.T) {
	t.Helper()
	var q string
	switch r.dialect.Name() {
	case "postgres":
		q = "SELECT state || ', ' || COALESCE(wait_event, '') || ': ' || query FROM pg_stat_activity WHERE application_name = '" + r.prefix + "' AND state <> 'idle'"
	case "mysql":
		q = "SELECT CONCAT(h.processlist_command, ' for ', h.processlist_time, ' s, ', COALESCE(h.processlist_state, ''), ': ', COALESCE(h.processlist_info, ''), " +
			// information_schema.innodb_trx is a cache, stale for as long as it is polled
			"IF(EXISTS (SELECT 1 FROM performance_schema.events_transactions_current e WHERE e.thread_id = h.thread_id AND e.state = 'ACTIVE'), ', in a transaction', ''), " +
			"', holds ', (SELECT COALESCE(GROUP_CONCAT(m.lock_status, ' ', m.lock_type, ' ', m.object_name), 'nothing') FROM performance_schema.metadata_locks m " +
			"WHERE m.owner_thread_id = h.thread_id AND (m.object_type = 'USER LEVEL LOCK' OR m.object_name LIKE '" + r.prefix + "%'))) AS doing " +
			"FROM performance_schema.session_connect_attrs a JOIN performance_schema.threads h ON h.processlist_id = a.processlist_id " +
			"WHERE a.attr_name = 'probe' AND a.attr_value = '" + r.prefix + "' " +
			"HAVING doing NOT LIKE '%, holds nothing' OR doing LIKE '%, in a transaction%'"
	default:
		return // the next write of another connection shows it
	}
	var left []string
	for start := time.Now(); time.Since(start) < gone; time.Sleep(50 * time.Millisecond) {
		rows, err := r.db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		left = nil
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			left = append(left, s)
		}
		if rows.Close(); len(left) == 0 {
			t.Logf("nobody left after %s", time.Since(start).Round(time.Millisecond))
			return
		}
	}
	t.Fatalf("after %s sessions of the store are still at it: %q", gone, left)
}

// advisoryKey is the number of the store's advisory lock of a name.
func advisoryKey(name string) int64 {
	h := sha256.Sum256([]byte("sqlrecorder:" + name))
	return int64(binary.BigEndian.Uint64(h[:8]))
}

// The matrix has a row for everything the store does to the database: each
// name it gives a write is some operation's site.
func TestMatrixHasEveryOperation(t *testing.T) {
	files, err := filepath.Glob("../*.go")
	if err != nil || len(files) < 10 {
		t.Fatal(files, err)
	}
	re := regexp.MustCompile(`s\.(read|write|again|ids)\((?:ctx|until), ("([^"]*)"|\w+)`)
	var found, rows []string
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range re.FindAllStringSubmatch(string(src), -1) {
			if m[2] == "op" {
				continue // named by its caller
			}
			found = append(found, m[3])
		}
	}
	for _, op := range operations {
		rows = append(rows, op.sites...)
	}
	slices.Sort(found)
	slices.Sort(rows)
	if rows = slices.Compact(rows); !slices.Equal(found, rows) {
		t.Fatalf("the store does %q, the matrix %q", found, rows)
	}
}
