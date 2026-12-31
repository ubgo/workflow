package sqltest

import (
	"context"
	"database/sql/driver"
	"strings"
	"sync/atomic"
)

// hookConnector opens connections of a driver that hand every statement, in
// lower case, to hook, and each row it reads as "row": it runs it with do, or
// not, and answers for it.
type hookConnector struct {
	drv  driver.Driver
	dsn  string
	hook func(query string, do func() error) error
}

func (c *hookConnector) Driver() driver.Driver { return c.drv }

func (c *hookConnector) Connect(context.Context) (driver.Conn, error) {
	in, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &hookConn{in, c}, nil
}

type hookConn struct {
	driver.Conn
	c *hookConnector
}

func (c *hookConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (res driver.Result, err error) {
	err = c.c.hook(strings.ToLower(query), func() (err error) {
		res, err = c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
		return err
	})
	return res, err
}

func (c *hookConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (rows driver.Rows, err error) {
	err = c.c.hook(strings.ToLower(query), func() (err error) {
		rows, err = c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
		return err
	})
	if err != nil && rows != nil {
		rows.Close()
		rows = nil
	}
	if rows != nil {
		rows = hookRows{rows, c.c.hook}
	}
	return rows, err
}

// hookRows hands each step to the next row to hook, as "row".
type hookRows struct {
	driver.Rows
	hook func(query string, do func() error) error
}

func (r hookRows) Next(dest []driver.Value) error {
	return r.hook("row", func() error { return r.Rows.Next(dest) })
}

// hook answers one statement with context.Canceled, as a driver may do when
// a ctx ends while the answer is on its way: the one f breaks the line at.
func (f fault) hook() (hook func(query string, do func() error) error, fired func() bool) {
	var armed, hit atomic.Bool
	return func(query string, do func() error) error {
		if f.after == nil || f.after.MatchString(query) {
			armed.Store(true)
		}
		if !armed.Load() || !f.word.MatchString(query) || !hit.CompareAndSwap(false, true) {
			return do()
		}
		if f.pass {
			if err := do(); err != nil {
				return err
			}
		}
		return context.Canceled
	}, hit.Load
}
