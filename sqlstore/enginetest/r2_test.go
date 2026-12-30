package enginetest_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestQueryTakesNoWriteLock (SQLite): a Query reads while another
// connection holds the database's write lock, so an operator's scan never
// stalls renewals and settles behind it, nor waits for them.
func TestQueryTakesNoWriteLock(t *testing.T) {
	e := enginetest.SQLite()
	s := e.Open(t, e.Loc(t))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := s.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer conn.ExecContext(context.Background(), "ROLLBACK")
	qctx, qcancel := context.WithTimeout(ctx, 2*time.Second)
	defer qcancel()
	if _, err := s.Backend().Query(qctx, backend.RunQuery{}); err != nil {
		t.Fatalf("a query while another connection writes: %v", err)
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
