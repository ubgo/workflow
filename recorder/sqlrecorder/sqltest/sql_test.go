package sqltest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql" // registered as "mysql"
	_ "github.com/jackc/pgx/v5/stdlib" // registered as "pgx"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/recordertest"
	"github.com/ubgo/workflow/recorder/sqlrecorder"
)

// engine is one database the tests run on.
type engine struct {
	name, env, driver string
	dialect           sqlrecorder.Dialect
}

var engines = []engine{
	{"postgres", "WFTEST_PG_DSN", "pgx", sqlrecorder.Postgres},
	{"mysql", "WFTEST_MYSQL_DSN", "mysql", sqlrecorder.MySQL},
}

// eachDB runs fn on every database, or on the ones only names, for a test that
// says nothing about the others: those get no subtest, so a skip means one
// thing, that a database's DSN is not set.
func eachDB(t *testing.T, fn func(t *testing.T, e engine, db *sql.DB), only ...string) {
	for _, e := range engines {
		if len(only) > 0 && !slices.Contains(only, e.name) {
			continue
		}
		t.Run(e.name, func(t *testing.T) {
			dsn := os.Getenv(e.env)
			if dsn == "" {
				t.Skipf("%s is not set", e.env)
			}
			db, err := sql.Open(e.driver, dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { db.Close() })
			fn(t, e, db)
		})
	}
}

// each runs fn on every database, with a way to open a fresh store.
func each(t *testing.T, fn func(t *testing.T, open func(t *testing.T) *sqlrecorder.Store)) {
	eachDB(t, func(t *testing.T, e engine, db *sql.DB) {
		fn(t, func(t *testing.T) *sqlrecorder.Store { return open(t, db, e.dialect) })
	})
}

// tables is a fresh table prefix; its tables are dropped after the test.
func tables(t *testing.T, db *sql.DB) string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	prefix := "t" + hex.EncodeToString(b) + "_"
	t.Cleanup(func() {
		for _, tb := range []string{"runs", "calls", "labels", "archive", "archive_calls", "archive_left"} {
			_, _ = db.Exec("DROP TABLE IF EXISTS " + prefix + tb)
		}
	})
	return prefix
}

func str(n int64) string { return strconv.FormatInt(n, 10) }

// open makes a store, with the default retries, under a fresh table prefix.
func open(t *testing.T, db *sql.DB, d sqlrecorder.Dialect) *sqlrecorder.Store {
	t.Helper()
	s, err := sqlrecorder.New(db, d, sqlrecorder.WithPrefix(tables(t, db)), sqlrecorder.WithArchiveTable())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStoreSuite(t *testing.T) {
	t.Parallel()
	each(t, func(t *testing.T, open func(t *testing.T) *sqlrecorder.Store) {
		recordertest.StoreSuite(t, func(t *testing.T) recorder.Store { return open(t) })
	})
}

var at = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// Keys that differ only in case are other keys; labels likewise.
func TestCaseKept(t *testing.T) {
	each(t, func(t *testing.T, open func(t *testing.T) *sqlrecorder.Store) {
		s, ctx := open(t), context.Background()
		for _, id := range []workflow.RunID{"Run1", "run1"} {
			if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: id, Flow: "F", Status: workflow.StatusRunning, At: at,
				Labels: map[string]string{"Tenant": "A", "tenant": "a"}}}); err != nil {
				t.Fatal(err)
			}
			if err := s.PutCalls(ctx, id, []recorder.Call{{Instance: "i", Attempt: 1, Key: "A#0", At: at}, {Instance: "i", Attempt: 1, Key: "a#0", At: at}}); err != nil {
				t.Fatal(err)
			}
		}
		for _, id := range []workflow.RunID{"Run1", "run1"} {
			r, err := s.Run(ctx, id)
			if err != nil || r.ID != id || len(r.Calls) != 2 || len(r.Labels) != 2 {
				t.Fatalf("%s: %+v %v", id, r, err)
			}
		}
		p, err := s.Runs(ctx, recorder.Query{Labels: map[string]string{"Tenant": "A"}})
		if err != nil || len(p.Runs) != 2 {
			t.Fatalf("label query %d %v", len(p.Runs), err)
		}
		if p, err := s.Runs(ctx, recorder.Query{Labels: map[string]string{"Tenant": "a"}}); err != nil || len(p.Runs) != 0 {
			t.Fatalf("a label matched in another case: %d %v", len(p.Runs), err)
		}
		if p, err := s.Runs(ctx, recorder.Query{Flow: "f"}); err != nil || len(p.Runs) != 0 {
			t.Fatalf("a flow matched in another case: %d %v", len(p.Runs), err)
		}
	})
}

// The longest keys the store takes land: run id, instance and call key at
// KeyLimit together, long labels, an error with a NUL byte and invalid UTF-8.
func TestLimits(t *testing.T) {
	each(t, func(t *testing.T, open func(t *testing.T) *sqlrecorder.Store) {
		s, ctx := open(t), context.Background()
		id := workflow.RunID(strings.Repeat("r", sqlrecorder.KeyLimit))
		labels := map[string]string{strings.Repeat("k", 3000): strings.Repeat("v", 70000)}
		if err := s.PutRun(ctx, recorder.RunWrite{Run: recorder.Run{ID: id, Flow: strings.Repeat("f", sqlrecorder.KeyLimit), Instance: strings.Repeat("i", sqlrecorder.KeyLimit),
			Status: workflow.StatusFailed, At: at, Labels: labels, Err: &recorder.Error{Msg: "nul\x00 \xff", Code: "c"}}}); err != nil {
			t.Fatal(err)
		}
		var calls []recorder.Call
		for i := range 600 {
			calls = append(calls, recorder.Call{Instance: strings.Repeat("i", sqlrecorder.KeyLimit), Attempt: 1,
				Key: fmt.Sprintf("%s#%d", strings.Repeat("c", sqlrecorder.KeyLimit-8), i), Action: strings.Repeat("a", 5000),
				Status: journal.StatusDone, At: at})
		}
		if err := s.PutCalls(ctx, id, calls); err != nil {
			t.Fatal(err)
		}
		r, err := s.Run(ctx, id)
		if err != nil || len(r.Calls) != 600 || r.Err == nil || r.Err.Msg != "nul\uFFFD \uFFFD" {
			t.Fatalf("run: %d calls, err %+v, %v", len(r.Calls), r.Err, err)
		}
		if p, err := s.Runs(ctx, recorder.Query{Labels: labels}); err != nil || len(p.Runs) != 1 {
			t.Fatalf("long label: %d %v", len(p.Runs), err)
		}
	})
}
