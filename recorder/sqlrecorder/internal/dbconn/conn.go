package dbconn

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

// Conn is the connection of a transaction, and the one way the store sends a
// statement (TestOneChokePoint). Each is written in the dialect's form, and
// none begins once ctx ended.
type Conn struct {
	c     *sql.Conn
	set   *Settings
	began bool // it answered a statement
	done  bool // its transaction is committed
	doubt bool // or may be
	big   bool // the next statement is a big one: see Expect
}

// Scanner is a row, to be read once.
type Scanner interface{ Scan(dest ...any) error }

// refused is the row of a query that never began.
type refused struct{ error }

func (r refused) Scan(...any) error { return r.error }

// Do runs a statement that returns no rows.
func (c *Conn) Do(ctx context.Context, q string, args ...any) (sql.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.Expect(ctx, sizeOf(args)); err != nil {
		return nil, err
	}
	res, err := c.c.ExecContext(c.uncut(ctx), c.set.Bind(q), args...)
	c.began = c.began || err == nil
	if err == nil && c.big { // what was big is there
		c.big = false
		err = c.quiet(ctx, silence)
	}
	return res, err
}

// sizeOf is about how many bytes the arguments of a statement take.
func sizeOf(args []any) (n int) {
	for _, a := range args {
		switch v := a.(type) {
		case []byte:
			n += len(v)
		case string:
			n += len(v)
		}
	}
	return n
}

// Expect tells the database that the client has size bytes to make ready and to
// send with the next statement. From bigWrite on, the client may keep it waiting
// for the write timeout until that statement ran, in place of silence: Postgres
// counts the time a client needs to send one statement as silence, and would cut
// it at each try. Do asks for what it sends.
func (c *Conn) Expect(ctx context.Context, size int) error {
	long := c.set.Timeout
	if long == 0 {
		long = longSilence
	}
	if size < bigWrite || c.big || long <= silence {
		return nil
	}
	c.big = true
	return c.quiet(ctx, long)
}

// quiet sets how long the database waits for the client in this transaction.
func (c *Conn) quiet(ctx context.Context, d time.Duration) error {
	var q string
	switch c.set.Dialect {
	case Postgres:
		q = fmt.Sprintf("SET LOCAL idle_in_transaction_session_timeout = %d", d.Milliseconds())
	case MySQL: // restore gives both back
		q = fmt.Sprintf("SET SESSION wait_timeout = %[1]d, SESSION net_read_timeout = %[1]d", seconds(d))
	default:
		return nil
	}
	_, err := c.c.ExecContext(ctx, q)
	return err
}

// all runs statements that take no argument.
func (c *Conn) all(ctx context.Context, stmts ...string) error {
	for _, q := range stmts {
		if _, err := c.Do(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// Of runs statements whose one argument is a run's id.
func (c *Conn) Of(ctx context.Context, run workflow.RunID, stmts ...string) error {
	for _, q := range stmts {
		if _, err := c.Do(ctx, q, string(run)); err != nil {
			return err
		}
	}
	return nil
}

// Row runs a query for one row.
func (c *Conn) Row(ctx context.Context, q string, args ...any) Scanner {
	if err := ctx.Err(); err != nil {
		return refused{err}
	}
	return c.c.QueryRowContext(c.uncut(ctx), c.set.Bind(q), args...)
}

// Rows runs a query and hands each row to fn, until ctx ends.
func (c *Conn) Rows(ctx context.Context, fn func(Scanner) error, q string, args ...any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rows, err := c.c.QueryContext(c.uncut(ctx), c.set.Bind(q), args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(rows); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return rows.Close()
}

// commit ends the transaction. One that was sent and not confirmed may have
// landed.
func (c *Conn) commit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := c.c.ExecContext(c.uncut(ctx), "COMMIT")
	c.done, c.doubt = err == nil, err != nil
	return err
}

// rollback ends a transaction that failed, or never began.
func (c *Conn) rollback(ctx context.Context) error {
	err := c.all(ctx, "ROLLBACK")
	if err != nil && strings.Contains(err.Error(), "no transaction is active") {
		return nil // SQLite's word for it; the others say nothing
	}
	return err
}

// uncut is the ctx a statement runs with: on SQLite one that does not end.
// What it would cut short is a short step on a local file, whose waits
// lockWait bounds, and drivers have left a statement open, or the database
// locked, after an interrupt.
func (c *Conn) uncut(ctx context.Context) context.Context {
	if c.set.Dialect == SQLite {
		return context.WithoutCancel(ctx)
	}
	return ctx
}
