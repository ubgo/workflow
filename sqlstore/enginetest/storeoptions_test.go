package enginetest_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestWithoutNotify: a store that sends no notification wakes nobody, so a
// worker with a far poll takes its start only when another write wakes it.
func TestWithoutNotify(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	e := enginetest.Postgres(dsn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	listenDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listenDB.Close() })
	ran := make(chan string, 8)
	fl := workflow.Define("silent", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "ran", func(context.Context) (string, error) { ran <- in; return in, nil })
	})
	loc := e.Loc(t)
	l := newHeard(listenDB)
	eng := engine.New(e.Open(t, loc, sqlstore.WithListener(l)).Backend(), engine.Poll(slowPoll), engine.Node("listener"))
	w := eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	loud := engine.New(e.Open(t, loc).Backend(), engine.Node("loud"))
	silent := engine.New(e.Open(t, loc, sqlstore.WithoutNotify()).Backend(), engine.Node("silent"))
	start := func(eng *engine.Engine, in string) {
		t.Helper()
		if _, err := fl.Start(ctx, eng, in); err != nil {
			t.Fatal(err)
		}
	}
	next := func() string {
		t.Helper()
		select {
		case in := <-ran:
			return in
		case <-time.After(quick):
			t.Fatal("no wake-up reached the worker")
			return ""
		}
	}
	runWorker(t, ctx, w)
	l.waiting(t, ctx, eng)
	start(loud, "first")
	next()
	until(t, ctx, "the notices of the first run's start and end", func() bool { return l.n.Load() >= 3 })
	l.waiting(t, ctx, eng)
	start(silent, "quiet")
	select {
	case in := <-ran:
		t.Fatalf("%s ran under a %v poll, though its write tells nobody", in, slowPoll)
	case <-time.After(time.Second):
	}
	start(loud, "second")
	if got := map[string]bool{next(): true, next(): true}; !got["quiet"] || !got["second"] {
		t.Fatalf("after the next wake-up %v ran, want both", got)
	}
}

// TestWithSchema: the tables stand in the schema the store is told, and a
// flow runs there.
func TestWithSchema(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	schema := enginetest.NewPrefix() + "schema"
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.ExecContext(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	st, err := sqlstore.Open(db, pg.Dialect{}, sqlstore.WithSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	fl := workflow.Define("in-schema", func(_ workflow.Ctx, in string) (string, error) { return "did " + in, nil })
	eng := engine.New(st.Backend(), engine.Poll(20*time.Millisecond))
	w := eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	runWorker(t, ctx, w)
	h, err := fl.Start(ctx, eng, "x")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := h.Result(ctx); err != nil || out != "did x" {
		t.Fatalf("result %q, %v", out, err)
	}
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+schema+"."+sqlstore.DefaultTablePrefix+"runs").Scan(&n); err != nil || n != 1 {
		t.Fatalf("the schema's runs table has %d rows, %v; want 1", n, err)
	}
}

// TestMetaRowMadeOnFirstWrite (SQLite): tables made by Contribution in an
// app's own migration have no meta row; the first write makes it, so every
// later write takes the write lock before it reads.
func TestMetaRowMadeOnFirstWrite(t *testing.T) {
	e := enginetest.SQLite()
	s := e.Open(t, e.Loc(t))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	meta := sqlstore.DefaultTablePrefix + "meta"
	if _, err := s.DB().ExecContext(ctx, "DELETE FROM "+meta); err != nil {
		t.Fatal(err)
	}
	fl := workflow.Define("meta-flow", func(ctx workflow.Ctx, i int) (int, error) { return i, nil })
	if _, err := fl.Start(ctx, engine.New(s.Backend()), 1); err != nil {
		t.Fatal(err)
	}
	var n int64
	if err := s.DB().QueryRowContext(ctx, "SELECT n FROM "+meta+" WHERE id = 1").Scan(&n); err != nil {
		t.Fatalf("the meta row after a write: %v", err)
	}
}
