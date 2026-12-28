package sqltest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"sync"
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

// each runs fn on every database whose DSN is set.
func each(t *testing.T, fn func(t *testing.T, open func(t *testing.T) *sqlrecorder.Store)) {
	for _, e := range engines {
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
			fn(t, func(t *testing.T) *sqlrecorder.Store { return open(t, db, e.dialect) })
		})
	}
}

// open makes a store under a fresh table prefix and drops its tables after.
func open(t *testing.T, db *sql.DB, d sqlrecorder.Dialect) *sqlrecorder.Store {
	t.Helper()
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	prefix := "t" + hex.EncodeToString(b) + "_"
	s, err := sqlrecorder.New(db, d, sqlrecorder.WithPrefix(prefix), sqlrecorder.WithArchiveTable(), sqlrecorder.WithRetries(20))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, tb := range []string{"runs", "calls", "labels", "archive"} {
			_, _ = db.Exec("DROP TABLE IF EXISTS " + prefix + tb)
		}
	})
	return s
}

func TestStoreSuite(t *testing.T) {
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
			if err := s.PutRun(ctx, recorder.Run{ID: id, Flow: "F", Status: workflow.StatusRunning, At: at,
				Labels: map[string]string{"Tenant": "A", "tenant": "a"}}); err != nil {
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
		if err := s.PutRun(ctx, recorder.Run{ID: id, Flow: strings.Repeat("f", sqlrecorder.KeyLimit), Instance: strings.Repeat("i", sqlrecorder.KeyLimit),
			Status: workflow.StatusFailed, At: at, Labels: labels, Err: &recorder.Error{Msg: "nul\x00 \xff", Code: "c"}}); err != nil {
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

// Writers on several connections that all create one run end with one row.
func TestConcurrentWriters(t *testing.T) {
	each(t, func(t *testing.T, open func(t *testing.T) *sqlrecorder.Store) {
		s, ctx := open(t), context.Background()
		var wg sync.WaitGroup
		errs := make(chan error, 32)
		for i := range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				w := at.Add(time.Duration(i) * time.Second)
				errs <- s.PutRun(ctx, recorder.Run{ID: "r1", Flow: "f", Status: workflow.StatusRunning, At: w, Labels: map[string]string{"n": fmt.Sprint(i)}})
				errs <- s.PutCalls(ctx, "r1", []recorder.Call{{Instance: "i", Attempt: 1, Key: "a#0", Status: journal.StatusRunning, At: w}})
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
		r, err := s.Run(ctx, "r1")
		if err != nil || len(r.Calls) != 1 || len(r.Labels) != 1 || !r.At.Equal(at.Add(15*time.Second)) {
			t.Fatalf("run %+v %v", r, err)
		}
	})
}

// A runs table made before the copied column existed gets it from Migrate.
func TestMigrateUpgradesOldTables(t *testing.T) {
	for _, e := range engines {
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
			ctx := context.Background()
			b := make([]byte, 4)
			_, _ = rand.Read(b)
			prefix := "u" + hex.EncodeToString(b) + "_"
			t.Cleanup(func() {
				for _, tb := range []string{"runs", "calls", "labels", "archive"} {
					_, _ = db.Exec("DROP TABLE IF EXISTS " + prefix + tb)
				}
			})
			s, err := sqlrecorder.New(db, e.dialect, sqlrecorder.WithPrefix(prefix))
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec("ALTER TABLE " + prefix + "runs DROP COLUMN copied"); err != nil {
				t.Fatal(err)
			}
			w := recorder.Run{ID: "r1", Status: workflow.StatusDone, At: at, Copied: at, Wrote: at}
			if err := s.PutRun(ctx, w); err == nil {
				t.Fatal("a write to the old table did not fail")
			}
			if err := s.Migrate(ctx); err != nil {
				t.Fatal(err)
			}
			if err := s.PutRun(ctx, w); err != nil {
				t.Fatal(err)
			}
			if r, err := s.Run(ctx, "r1"); err != nil || !r.Copied.Equal(at) {
				t.Fatalf("after the upgrade %+v %v", r, err)
			}
		})
	}
}
