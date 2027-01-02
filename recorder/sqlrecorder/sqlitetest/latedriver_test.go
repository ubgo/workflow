package sqlitetest

import (
	"context"
	"database/sql/driver"
	"strings"
	"sync/atomic"
)

// lateConnector opens connections of a driver, whose statement takes effect and
// is then reported as cancelled, as a driver may do when a ctx ends while the
// answer is on its way. The first statement that contains Word runs, or with
// Never does not, and answers context.Canceled.
type lateConnector struct {
	Drv   driver.Driver
	DSN   string
	Word  string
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
	return strings.Contains(query, c.c.Word) && c.c.hit.CompareAndSwap(false, true)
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
