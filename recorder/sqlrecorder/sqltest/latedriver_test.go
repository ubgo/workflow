package sqltest

import (
	"context"
	"database/sql/driver"
	"regexp"
	"strings"
	"sync/atomic"
)

// lateConnector opens connections of a driver, whose statement takes effect
// and is then reported as cancelled, as a driver may do when a ctx ends while
// the answer is on its way. The first statement that
// matches Word runs, or with Never does not, and answers context.Canceled.
type lateConnector struct {
	Drv   driver.Driver
	DSN   string
	Word  *regexp.Regexp
	After *regexp.Regexp // once a statement matched this
	seen  atomic.Bool
	Never bool
	hit   atomic.Bool
}

// Hit reports whether the statement came.
func (c *lateConnector) Hit() bool { return c.hit.Load() }

// Driver implements driver.Connector.
func (c *lateConnector) Driver() driver.Driver { return c.Drv }

// Connect implements driver.Connector.
func (c *lateConnector) Connect(context.Context) (driver.Conn, error) {
	in, err := c.Drv.Open(c.DSN)
	if err != nil {
		return nil, err
	}
	return &lateConn{in, c}, nil
}

type lateConn struct {
	driver.Conn
	c *lateConnector
}

func (c *lateConn) late(query string) bool {
	if c.c.After != nil && c.c.After.MatchString(strings.ToLower(query)) {
		c.c.seen.Store(true)
	}
	return (c.c.After == nil || c.c.seen.Load()) && c.c.Word.MatchString(strings.ToLower(query)) && c.c.hit.CompareAndSwap(false, true)
}

// ExecContext implements driver.ExecerContext.
func (c *lateConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.c.Never && c.late(query) {
		return nil, context.Canceled
	}
	res, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
	if err == nil && c.late(query) {
		return nil, context.Canceled
	}
	return res, err
}

// QueryContext implements driver.QueryerContext.
func (c *lateConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	if err == nil && c.late(query) {
		rows.Close()
		return nil, context.Canceled
	}
	return rows, err
}

// BeginTx implements driver.ConnBeginTx.
func (c *lateConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}
