package dbconn

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"slices"
	"testing"
	"time"
)

// A pause ends when its ctx does.
func TestPauseEndsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if pause(ctx, time.Hour) || pause(ctx, 0) {
		t.Fatal("the pause went on after its ctx ended")
	}
	if !pause(context.Background(), time.Microsecond) {
		t.Fatal("a pause that ran out reported an ended ctx")
	}
}

// What outlives a ctx ends one write timeout after it, and not before the
// ctx did; with no timeout it does not end.
func TestOutlive(t *testing.T) {
	const timeout = 100 * time.Millisecond
	ctx, end := context.WithCancel(context.Background())
	out, cancel := (&Pool{set: Settings{Timeout: timeout}}).Outlive(ctx)
	defer cancel()
	never, cancel := (&Pool{}).Outlive(ctx)
	defer cancel()
	if !pause(out, 3*timeout) {
		t.Fatal("it ended while its ctx lived")
	}
	end()
	if start := time.Now(); pause(out, 50*timeout) || time.Since(start) < timeout {
		t.Fatalf("it ended after %s, want %s", time.Since(start), timeout)
	}
	if cause := context.Cause(out); !errors.Is(cause, ErrSlow) || !errors.Is(cause, context.Canceled) {
		t.Fatal(cause)
	}
	if never.Err() != nil {
		t.Fatal("with no write timeout it ended")
	}
}

// Only a big write asks for more patience, for as long as the write timeout, and
// gives it back once it is there. SQLite has no session to end.
func TestExpect(t *testing.T) {
	const pgBack = "SET LOCAL idle_in_transaction_session_timeout = 10000"
	for _, c := range []struct {
		dialect string
		timeout time.Duration
		want    []string
	}{
		{Postgres, time.Minute, []string{"small", "SET LOCAL idle_in_transaction_session_timeout = 60000", "big", pgBack, "small"}},
		{Postgres, 0, []string{"small", "SET LOCAL idle_in_transaction_session_timeout = 3600000", "big", pgBack, "small"}},
		{MySQL, time.Minute, []string{"small", "SET SESSION wait_timeout = 60, SESSION net_read_timeout = 60", "big",
			"SET SESSION wait_timeout = 10, SESSION net_read_timeout = 10", "small"}},
		{Postgres, time.Second, []string{"small", "big", "small"}}, // it has the write timeout from its start
		{SQLite, time.Minute, []string{"small", "big", "small"}},
	} {
		db := &told{}
		sc, err := sql.OpenDB(db).Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		conn := &Conn{c: sc, set: &Settings{Dialect: c.dialect, Timeout: c.timeout, Bind: func(q string) string { return q }}}
		for _, w := range []struct {
			q string
			n int
		}{{"small", bigWrite - 1}, {"big", bigWrite}, {"small", 0}} {
			if _, err := conn.Do(t.Context(), w.q, make([]byte, w.n)); err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Equal(db.stmts, c.want) {
			t.Errorf("%s, %s: %q, want %q", c.dialect, c.timeout, db.stmts, c.want)
		}
	}
}

// told is a database that keeps the statements it was sent.
type told struct{ stmts []string }

func (d *told) Connect(context.Context) (driver.Conn, error) { return d, nil }
func (d *told) Driver() driver.Driver                        { return nil }
func (d *told) Prepare(string) (driver.Stmt, error)          { return nil, driver.ErrSkip }
func (d *told) Close() error                                 { return nil }
func (d *told) Begin() (driver.Tx, error)                    { return nil, driver.ErrSkip }
func (d *told) ExecContext(_ context.Context, stmt string, _ []driver.NamedValue) (driver.Result, error) {
	d.stmts = append(d.stmts, stmt)
	return driver.RowsAffected(1), nil
}
