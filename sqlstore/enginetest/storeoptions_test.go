package enginetest_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// noticeOn listens on a channel of its own accord; the answer waits for the next
// notice since, and says which session sent it.
func noticeOn(t *testing.T, ctx context.Context, dsn, channel string) (sender func() uint32) {
	t.Helper()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal("the test database cannot be reached") // the error may hold its address
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{channel}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	return func() uint32 {
		t.Helper()
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return n.PID
	}
}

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
	louds := e.Open(t, loc)
	loud := engine.New(louds.Backend(), engine.Node("loud"))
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
	l.atLeast(t, ctx, 3, "the notices of the first run's start and end")
	l.waiting(t, ctx, eng)
	// Postgres delivers notices in the order of the commits, so the first one from
	// here on says whether the silent start sent any.
	sender := noticeOn(t, ctx, dsn, louds.WakeChannel())
	start(silent, "quiet")
	louds.DB().SetMaxOpenConns(1) // the loud start is of one session
	var pid uint32
	if err := louds.DB().QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	select {
	case in := <-ran:
		t.Fatalf("%s ran under a %v poll, though its write tells nobody", in, slowPoll)
	default:
	}
	start(loud, "second")
	if got := sender(); got != pid {
		t.Fatalf("the first notice after the silent start is of session %d, want the loud one's, %d", got, pid)
	}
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
