package sqlrecorder

import (
	"context"
	"database/sql"
	"strings"

	"github.com/ubgo/workflow"
)

// conn is the connection of a transaction, and the one way the store sends a
// statement (TestOneChokePoint). Each is written in the dialect's form, and
// none begins once ctx ended.
type conn struct {
	c     *sql.Conn
	d     Dialect
	began bool // it answered a statement
	done  bool // its transaction is committed
	doubt bool // or may be
}

type scanner interface{ Scan(dest ...any) error }

// refused is the row of a query that never began.
type refused struct{ error }

func (r refused) Scan(...any) error { return r.error }

func (c *conn) exec(ctx context.Context, q string, args ...any) (sql.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	res, err := c.c.ExecContext(c.uncut(ctx), c.d.bind(q), args...)
	c.began = c.began || err == nil
	return res, err
}

// all runs statements that take no argument.
func (c *conn) all(ctx context.Context, stmts ...string) error {
	for _, q := range stmts {
		if _, err := c.exec(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// of runs statements whose one argument is a run's id.
func (c *conn) of(ctx context.Context, run workflow.RunID, stmts ...string) error {
	for _, q := range stmts {
		if _, err := c.exec(ctx, q, string(run)); err != nil {
			return err
		}
	}
	return nil
}

// row runs a query for one row.
func (c *conn) row(ctx context.Context, q string, args ...any) scanner {
	if err := ctx.Err(); err != nil {
		return refused{err}
	}
	return c.c.QueryRowContext(c.uncut(ctx), c.d.bind(q), args...)
}

// rows runs a query and hands each row to fn, until ctx ends.
func (c *conn) rows(ctx context.Context, fn func(scanner) error, q string, args ...any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rows, err := c.c.QueryContext(c.uncut(ctx), c.d.bind(q), args...)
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
func (c *conn) commit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := c.c.ExecContext(c.uncut(ctx), "COMMIT")
	c.done, c.doubt = err == nil, err != nil
	return err
}

// rollback ends a transaction that failed, or never began.
func (c *conn) rollback(ctx context.Context) error {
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
func (c *conn) uncut(ctx context.Context) context.Context {
	if c.d.name == SQLite.name {
		return context.WithoutCancel(ctx)
	}
	return ctx
}
