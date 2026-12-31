package sqltest

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite" // registered as "sqlite"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

const (
	bound = 2 * time.Second // the write timeout, and a Migrate's ctx
	slack = 4 * time.Second // what a call may take past its bound: the 3 seconds promised, and one for a machine at work
	gone  = 3 * time.Second // when no session of the store holds or waits any more: a lock wait of a second, which MySQL looks at once a second
)

var (
	servers  = []string{"postgres", "mysql"}
	everyone = []string{"postgres", "mysql", "sqlite", "sqlite wal"}
	journals = []string{"postgres", "mysql", "sqlite"} // where SQLite's journal makes no difference

	// change is the first statement of an operation that changes something
	change = regexp.MustCompile(`insert into |delete (t )?from |update t|alter table |create (table|index) `)
	commit = regexp.MustCompile(`(?i)commit`)
)

// way is one way an operation is held up or cut short, and what the store
// promises of it (its doc.go, and P1 to P8 of the design's capabilities).
type way struct {
	name    string
	promise string
	engines []string
	applies func(op operation) bool
	hold    func(t *testing.T, r rig, op operation) (release func()) // it goes on while the operation runs
	passes  func(engine string, op operation) bool                   // it does not hold the operation up
	cancel  bool                                                     // the caller gives up early
	line    func(op operation) *fault                                // what breaks the connection
	app     map[string]string                                        // what the app's DSN adds, by dialect
	large   int                                                      // the MiB in a call's output
	limit   time.Duration                                            // the write timeout, and the ctx of what has only that; 0: bound
	opts    []sqlrecorder.Option
}

func always(operation) bool                               { return true }
func never(string, operation) bool                        { return false }
func anyway(string, operation) bool                       { return true }
func onRows(op operation) bool                            { return len(op.rows) > 0 }
func onTables(op operation) bool                          { return !op.fresh }
func aWrite(op operation) bool                            { return !op.fresh && !op.ddl && !op.reads }
func aChange(op operation) bool                           { return !op.reads }
func aLook(op operation) bool                             { return op.reads && op.sites[0] == "migrate" }
func lockRows(t *testing.T, r rig, op operation) func()   { return r.lockRows(t, op) }
func lockTables(t *testing.T, r rig, op operation) func() { return r.lockTables(t, op) }

// freeReads: a Migrate with nothing missing locks no table, and on SQLite no
// read waits for a writer that did not come to its commit.
func freeReads(engine string, op operation) bool {
	return aLook(op) || op.reads && strings.HasPrefix(engine, "sqlite")
}

var ways = []way{
	{name: "row lock", promise: "P2, P3", engines: servers, applies: onRows, passes: never, hold: lockRows},
	{name: "table lock", promise: "P2, P8", engines: everyone, applies: always, passes: freeReads, hold: lockTables},
	{name: "long reader", promise: "P2, P8", engines: everyone, applies: onTables, passes: func(engine string, op operation) bool {
		// a commit in a rollback journal waits for readers, one in a WAL never does
		return op.reads || engine == "sqlite wal" || engine != "sqlite" && aWrite(op)
	}, hold: func(t *testing.T, r rig, _ operation) func() { return r.read(t) }},
	{name: "behind a waiting ALTER", promise: "P2, P8", engines: servers, applies: func(op operation) bool { return aWrite(op) || op.reads },
		passes: func(_ string, op operation) bool { return aLook(op) || op.name == "archived" }, hold: waitingAlter},
	{name: "busy pool of one", promise: "P2, P6", engines: journals, applies: always, passes: never, hold: busyPool},
	{name: "cancelled at a lock", promise: "P1, P3", engines: journals, applies: always, passes: freeReads, cancel: true, hold: lockTables},
	{name: "cancelled at a row", promise: "P1, P3", engines: servers, applies: onRows, passes: never, cancel: true, hold: lockRows},
	{name: "cancelled at a busy pool", promise: "P1", engines: journals, applies: always, passes: never, cancel: true, hold: busyPool},
	{name: "cut at a statement", promise: "P3, P7", engines: journals, limit: time.Minute, applies: always,
		line: func(op operation) *fault { return &fault{word: op.breaks()} }},
	{name: "cut at the commit", promise: "P3, P7", engines: everyone, limit: time.Minute, applies: aChange,
		line: func(op operation) *fault { return &fault{after: change, word: commit} }},
	{name: "cut after the commit", promise: "P3, P7", engines: everyone, limit: time.Minute, applies: aChange,
		line: func(op operation) *fault { return &fault{after: change, word: commit, pass: true} }},
	{name: "silent at a statement", promise: "P2, P5", engines: servers, applies: always,
		line: func(op operation) *fault { return &fault{word: op.breaks(), silent: true} }},
	{name: "silent at the commit", promise: "P2, P5", engines: servers, applies: aChange,
		line: func(op operation) *fault { return &fault{after: change, word: commit, silent: true} }},
	{name: "silent after the commit", promise: "P2, P5", engines: servers, applies: aChange,
		line: func(op operation) *fault { return &fault{after: change, word: commit, silent: true, pass: true} }},
	{name: "silent while the server sends", promise: "P5", engines: servers, applies: func(op operation) bool { return op.large }, large: 24, // more than the buffers on the way hold
		line: func(op operation) *fault { return &fault{flood: 1 << 20, silent: true} }},
	{name: "large rows", promise: "P7", engines: journals, applies: func(op operation) bool { return op.large }, large: 12, passes: anyway,
		limit: time.Minute, hold: func(*testing.T, rig, operation) func() { return func() {} }},
	{name: "autocommit off", promise: "P6", engines: []string{"mysql"}, limit: time.Minute, applies: always, passes: anyway,
		app: map[string]string{"mysql": "&autocommit=0"}, hold: func(t *testing.T, r rig, _ operation) func() {
			r.own.SetMaxOpenConns(1)
			var n int // it leaves the pool's one connection in a transaction
			if err := r.own.QueryRow("SELECT COUNT(*) FROM mysql.help_topic").Scan(&n); err != nil {
				t.Fatal(err)
			}
			return func() {}
		}},
	{name: "short limits of the app", promise: "P6", engines: journals, limit: time.Minute, applies: always, passes: anyway,
		app: shortLimits, opts: []sqlrecorder.Option{sqlrecorder.WithRetries(0)}, hold: pastShortLimits},
}

// shortLimits are limits an app may give its sessions, in its DSN.
var shortLimits = map[string]string{"postgres": "&statement_timeout=300&transaction_timeout=400", "mysql": "&max_execution_time=300"}

// pastShortLimits holds the tables until the operation has waited for them
// for longer than shortLimits let a session of the app wait.
func pastShortLimits(t *testing.T, r rig, op operation) func() {
	free := r.lockTables(t, op)
	ctx, stop := context.WithCancel(context.Background())
	freed := make(chan struct{})
	go func() {
		defer close(freed)
		if err := r.appGivesUp(ctx, op); err != nil && ctx.Err() == nil {
			t.Error(err)
		}
		free()
	}()
	return func() { stop(); <-freed }
}

// appGivesUp waits until the operation waits for what lockTables holds, then
// waits for the same in a session of the app, and returns once the app's own
// limits ended that one: they would have ended the operation's too, which
// waits for longer. It ends with ctx, for an operation that never waits.
func (r rig) appGivesUp(ctx context.Context, op operation) error {
	name := r.dialect.Name()
	if name != "sqlite" { // which has no such limits, and shows nobody who waits
		if err := r.waitsOr(1, func() bool { return ctx.Err() != nil }); err != nil {
			return err
		}
	}
	db, err := sql.Open(r.engine.driver, r.dsn+shortLimits[name])
	if err != nil {
		return err
	}
	defer db.Close()
	c, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	prepare, wait, ended := "PRAGMA busy_timeout = 300", "BEGIN IMMEDIATE", "database is locked"
	switch name {
	case "postgres": // the longer of its two limits
		prepare, wait, ended = "BEGIN; SET LOCAL statement_timeout = 0", "LOCK TABLE "+r.prefix+"runs IN ACCESS SHARE MODE", "25P04"
		if op.fresh {
			wait = fmt.Sprintf("SELECT pg_advisory_xact_lock(%d)", advisoryKey("migrate:"+r.prefix))
		}
	case "mysql":
		prepare, wait, ended = "DO 0", "SELECT COUNT(*) FROM "+r.prefix+"runs", "Error 3024"
		if op.fresh {
			wait = "SELECT GET_LOCK(CONCAT('sqlrecorder:', LEFT(SHA2(CONCAT(DATABASE(), '/" + r.prefix + "'), 256), 40)), 60)"
		}
	}
	if _, err := c.ExecContext(ctx, prepare); err != nil {
		return err
	}
	if _, err := c.ExecContext(ctx, wait); err == nil || !strings.Contains(err.Error(), ended) {
		return fmt.Errorf("the app's own wait did not end by its limits: %v", err)
	}
	return nil
}

// busyPool is an app whose other work has the pool's only connection.
func busyPool(t *testing.T, r rig, _ operation) func() {
	r.own.SetMaxOpenConns(1)
	c, err := r.own.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return func() { c.Close() }
}

// waitingAlter is another program's ALTER of runs, behind a long reader.
func waitingAlter(t *testing.T, r rig, _ operation) func() {
	end := r.read(t)
	done := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _, err := r.db.ExecContext(ctx, "ALTER TABLE "+r.prefix+"runs ADD COLUMN zz INT"); done <- err }()
	r.blocked(t, 1)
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
	_ = flag.Set("test.parallel", "26")
	os.Exit(m.Run())
}

// Every operation, held up or cut short every way, on every engine: the call
// returns within its bound; soon after no session of the store holds or
// waits for a lock; the operation then works on the same pool; and what it
// wrote is there once.
func TestMatrix(t *testing.T) {
	t.Parallel()
	for _, w := range ways {
		t.Run(w.name, func(t *testing.T) {
			t.Parallel()
			for _, op := range operations {
				if !w.applies(op) {
					continue
				}
				t.Run(op.name, func(t *testing.T) {
					t.Parallel()
					each := atOnce
					if w.large > 0 { // those work more than they wait
						each = eachRig
					}
					each(t, func(t *testing.T, r rig) { cell(t, r, w, op) }, w.engines...)
				})
			}
		})
	}
}

func cell(t *testing.T, r rig, w way, op operation) {
	if w.cancel && w.passes(r.engine.name, op) {
		return // it does not wait, so there is nothing to give up
	}
	if w.large > 0 {
		r.body = bytes.Repeat([]byte("0123456789abcdef"), w.large<<20/16)
	}
	op.setup(t, r)
	w.limit = cmp.Or(w.limit, bound)
	if w.line != nil && op.sites[0] == "migrate" && !op.reads {
		// no second try: MySQL cannot take a change of a table back, so the
		// next Migrate would find nothing to do. Time enough for the first.
		w.limit = max(w.limit, 4*bound)
	}
	for ; !try(t, r, w, op); w.limit *= 2 {
		t.Logf("too busy to come to the break within %s: again, with more time", w.limit)
	}
}

// try is cell with w.limit. It reports false, with nothing done, when the
// operation ran out of time before the line it was to lose broke.
func try(t *testing.T, r rig, w way, op operation) bool {
	limit := w.limit
	if slices.ContainsFunc(op.sites, func(s string) bool { return strings.HasPrefix(s, "prune ") || strings.HasPrefix(s, "trim ") }) && !w.cancel {
		limit += 2 * time.Second // beside its run: whether the database still answers
	}
	s, heal := r.probe(t, w, op)
	release := func() {}
	if w.hold != nil {
		release = w.hold(t, r, op)
	}
	release = sync.OnceFunc(release)
	defer release()

	ctx := context.Background()
	if op.reads || op.sites[0] == "migrate" { // its bound is its ctx
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limit)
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
		t.Fatalf("%s after its bound it still runs", slack)
	}
	t.Logf("%s: %v", time.Since(start).Round(time.Millisecond), err)
	if w.hold != nil {
		if held := !w.passes(r.engine.name, op); held != errors.Is(err, context.DeadlineExceeded) || !held && err != nil {
			t.Errorf("held up: %v, but it returned %v", held, err)
		}
	} else if !heal() {
		if errors.Is(err, context.DeadlineExceeded) && w.limit < 4*bound {
			return false
		}
		t.Fatal("the line never broke")
	}
	within := gone
	if w.line != nil && w.line(op).silent { // P5: the server first waits out the silence, never longer than a write may take
		within += min(w.limit, 10*time.Second)
	}
	r.nobodyLeft(t, within)

	release()
	s = r.store(t, r.own) // with time enough
	if err := op.run(context.Background(), s); err != nil {
		t.Fatalf("again, on the same pool: %v", err)
	}
	if err := op.check(r); err != nil {
		t.Fatal(err)
	}
	if err := s.PutRun(context.Background(), recorder.RunWrite{Run: recorder.Run{ID: "next", Flow: "f", Status: workflow.StatusRunning, At: at}}); err != nil {
		t.Fatal(err)
	}
	r.exec(t, "DELETE FROM "+r.prefix+"runs WHERE id = 'next'") // from another session: nothing is locked
	return true
}

// probe gives the rig a second store on its tables, whose sessions carry the
// rig's prefix as their name, over w's line. heal mends the line and reports
// whether it had broken.
func (r *rig) probe(t *testing.T, w way, op operation) (s *sqlrecorder.Store, heal func() bool) {
	t.Helper()
	dsn, drv := r.dsn+w.app[r.dialect.Name()], r.engine.driver
	switch r.dialect.Name() {
	case "postgres":
		dsn += "&application_name=" + r.prefix
	case "mysql":
		dsn += "&connectionAttributes=probe:" + r.prefix
	}
	heal = func() bool { return true }
	if w.line != nil && r.dialect.Name() == "sqlite" { // no line: the driver answers with an error
		var hook func(string, func() error) error
		hook, heal = w.line(op).hook()
		r.own = sql.OpenDB(&hookConnector{r.db.Driver(), dsn, hook})
	} else {
		if w.line != nil {
			p := newProxy(t, r.engine, dsn, *w.line(op))
			r.line = p
			drv, dsn, heal = p.driver, p.dsn, func() bool { p.heal(); return p.fired.Load() }
		}
		var err error
		if r.own, err = sql.Open(drv, dsn); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { r.own.Close() })
	return r.store(t, r.own, append([]sqlrecorder.Option{sqlrecorder.WithWriteTimeout(cmp.Or(w.limit, bound))}, w.opts...)...), heal
}

// store is another store on the rig's tables, over a pool of its own.
func (r rig) store(t *testing.T, db *sql.DB, opts ...sqlrecorder.Option) *sqlrecorder.Store {
	t.Helper()
	s, err := sqlrecorder.New(db, r.dialect, append([]sqlrecorder.Option{sqlrecorder.WithPrefix(r.prefix), sqlrecorder.WithArchiveTable()}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// nobodyLeft waits until no session of the probe is in a transaction, runs a
// statement, or holds or waits for a lock.
func (r rig) nobodyLeft(t *testing.T, within time.Duration) {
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
	start := time.Now()
	if !eventually(within, func() bool {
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
		rows.Close()
		return len(left) == 0
	}) {
		t.Fatalf("after %s sessions of the store are still at it: %q", within, left)
	}
	t.Logf("nobody left after %s", time.Since(start).Round(time.Millisecond))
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
	re := regexp.MustCompile(`\.(read|write|bounded|again|find)\((?:(?:ctx|until), )+("([^"]*)"|\w+)`)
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
	if found, rows = slices.Compact(found), slices.Compact(rows); !slices.Equal(found, rows) {
		t.Fatalf("the store does %q, the matrix %q", found, rows)
	}
}

// Every way of the matrix proves a promise, and each of the eight is proven
// by a way or named by a test.
func TestEveryPromiseIsTested(t *testing.T) {
	number := regexp.MustCompile(`P[1-8]\b`)
	by := map[string]int{}
	for _, w := range ways {
		found := number.FindAllString(w.promise, -1)
		if len(found) == 0 {
			t.Errorf("%q proves nothing", w.name)
		}
		for _, p := range found {
			by[p]++
		}
	}
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range regexp.MustCompile(`// \((P[1-8](?:, P[1-8])*)\)\nfunc Test`).FindAllStringSubmatch(string(src), -1) {
			for _, p := range number.FindAllString(m[1], -1) {
				by[p]++
			}
		}
	}
	if t.Logf("%v", by); len(by) != 8 {
		t.Fatalf("tested are only %v", by)
	}
}
