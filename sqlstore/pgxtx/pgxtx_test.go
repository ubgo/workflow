package pgxtx

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// pgConn opens a pgx connection to the Postgres the tests run on
// (WFTEST_PG_DSN), or skips, and a table of the test's own.
func pgConn(t *testing.T) (*pgx.Conn, string) {
	dsn := os.Getenv("WFTEST_PG_DSN")
	if dsn == "" && os.Getenv("WFTEST_NEED_PG") != "" {
		t.Fatal("WFTEST_NEED_PG is set, and WFTEST_PG_DSN is not")
	}
	if dsn == "" {
		t.Skip("WFTEST_PG_DSN is not set")
	}
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	var b [6]byte
	_, _ = rand.Read(b[:])
	tbl := "pgxtx_" + hex.EncodeToString(b[:])
	if _, err := c.Exec(ctx, "CREATE TABLE "+tbl+" (id BIGINT PRIMARY KEY, name TEXT, at TIMESTAMPTZ, n INTEGER)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = c.Exec(ctx, "DROP TABLE IF EXISTS "+tbl)
		_ = c.Close(ctx)
	})
	return c, tbl
}

func count(t *testing.T, c *pgx.Conn, tbl string) int {
	var n int
	if err := c.QueryRow(context.Background(), "SELECT COUNT(*) FROM "+tbl).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestRunCommitsWithTheApp: writes made through the view commit with the
// app's pgx transaction and roll back with it; reads through the view see
// the transaction's own writes, with values database/sql can scan.
func TestRunCommitsWithTheApp(t *testing.T) {
	c, tbl := pgConn(t)
	ctx := context.Background()
	for _, commit := range []bool{false, true} {
		tx, err := c.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		at := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
		err = Run(ctx, tx, func(stx *sql.Tx) error {
			if _, err := stx.ExecContext(ctx, "INSERT INTO "+tbl+" (id, name, at, n) VALUES ($1, $2, $3, $4)", 1, "a", at, 7); err != nil {
				return err
			}
			var name string
			var got time.Time
			var n int64
			if err := stx.QueryRowContext(ctx, "SELECT name, at, n FROM "+tbl+" WHERE id = $1", 1).Scan(&name, &got, &n); err != nil {
				return err
			}
			if name != "a" || !got.Equal(at) || n != 7 {
				t.Errorf("read back %q %s %d", name, got, n)
			}
			// The view's own Commit ends nothing.
			return stx.Commit()
		})
		if err != nil {
			t.Fatal(err)
		}
		if commit {
			err = tx.Commit(ctx)
		} else {
			err = tx.Rollback(ctx)
		}
		if err != nil {
			t.Fatal(err)
		}
		want := 0
		if commit {
			want = 1
		}
		if got := count(t, c, tbl); got != want {
			t.Fatalf("commit=%v: %d rows, want %d", commit, got, want)
		}
	}
}

// heard is a transaction that keeps the statements it gets.
type heard struct{ got []string }

func (h *heard) Exec(_ context.Context, q string, _ ...any) (pgconn.CommandTag, error) {
	h.got = append(h.got, q)
	return pgconn.CommandTag{}, nil
}

func (h *heard) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, ErrUnsupported }

// TestTheViewOutlivesItsCtx: ctx ends between two statements. What takes the first
// one back, sent with a ctx of its own, still reaches the app's transaction.
func TestTheViewOutlivesItsCtx(t *testing.T) { synctest.Test(t, viewOutlivesItsCtx) }

func viewOutlivesItsCtx(t *testing.T) {
	h := &heard{}
	ctx, cancel := context.WithCancel(context.Background())
	const undo = "ROLLBACK TO SAVEPOINT s"
	err := Run(ctx, h, func(stx *sql.Tx) error {
		if _, err := stx.ExecContext(ctx, "SAVEPOINT s"); err != nil {
			t.Fatal(err)
		}
		cancel()
		synctest.Wait() // database/sql would end the view in a goroutine of its own
		_, err := stx.ExecContext(context.WithoutCancel(ctx), undo)
		return err
	})
	if err != nil || !slices.Contains(h.got, undo) {
		t.Fatalf("%v; the transaction got %d statements, and the undo: %v", err, len(h.got), slices.Contains(h.got, undo))
	}
	if err := Run(ctx, h, func(*sql.Tx) error { t.Error("fn ran"); return nil }); !errors.Is(err, context.Canceled) {
		t.Errorf("Run under a ctx that has ended: %v", err)
	}
}

// TestRunReturnsFnError: fn's error comes back, and a failed statement
// carries Postgres's error.
func TestRunReturnsFnError(t *testing.T) {
	c, tbl := pgConn(t)
	ctx := context.Background()
	tx, err := c.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	boom := errors.New("boom")
	if err := Run(ctx, tx, func(*sql.Tx) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("Run: %v, want fn's error", err)
	}
	err = Run(ctx, tx, func(stx *sql.Tx) error {
		_, err := stx.ExecContext(ctx, "INSERT INTO "+tbl+" (id) VALUES ($1), ($1)", 2)
		return err
	})
	if err == nil {
		t.Fatal("a duplicate key was accepted")
	}
	if err := Run(ctx, nil, func(*sql.Tx) error { return nil }); err == nil {
		t.Fatal("Run without a transaction was accepted")
	}
}
