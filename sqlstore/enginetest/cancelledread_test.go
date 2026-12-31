package enginetest_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	sqlitedriver "modernc.org/sqlite"
)

// TestCancelledReadsLeaveNoOldSnapshot (SQLite): reads of the store whose ctx
// ends at any moment never leave a connection behind that still reads an old
// snapshot of the file. With the driver version this module pins, a cancelled
// query did, now and then: the next pass on that connection read a run
// without the results saved since and made its calls again (TestInvariants,
// "the saved result of a#0 changed"), and writes failed with "database is
// locked (517)". So the ctx of each read ends at each moment of each of its
// statements in turn.
func TestCancelledReadsLeaveNoOldSnapshot(t *testing.T) {
	ctx, e := t.Context(), enginetest.SQLite()
	loc := e.Loc(t)
	healthy := e.Open(t, loc)
	other, c := healthy.Backend(), &cutter{}
	db := sql.OpenDB(cutConnector{healthy.DB().Driver(), loc + "?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)", c})
	t.Cleanup(func() { c.settle(); _ = db.Close() })
	db.SetMaxOpenConns(1)
	s, err := sqlstore.Open(db, sqlite.Dialect{})
	if err != nil {
		t.Fatal(err)
	}
	be, first := s.Backend(), planRun()
	if _, err := other.Create(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err := other.SetPaused(ctx, backend.PauseTarget{Flow: "paused"}, true); err != nil {
		t.Fatal(err)
	}
	last := first.ID
	for name, read := range map[string]func(ctx context.Context){
		"now":    func(ctx context.Context) { _, _ = be.Now(ctx) },
		"paused": func(ctx context.Context) { _, _ = be.Paused(ctx) },
		"query":  func(ctx context.Context) { _, _ = be.Query(ctx, backend.RunQuery{}) },
		"get":    func(ctx context.Context) { _, _ = be.Get(ctx, workflow.RunRef{ID: last}) },
	} {
		for _, m := range moments(t) {
			for k := 1; ; k++ {
				short, cancel := context.WithCancel(ctx)
				c.arm(k, m, cancel)
				read(short)
				cancel()
				if c.off() { // the read has fewer statements
					if k == 1 {
						t.Fatalf("%s: no statement met", name)
					}
					break
				}
				nr := planRun()
				if _, err := other.Create(ctx, nr); err != nil {
					t.Fatal(err)
				}
				if r, err := be.Get(ctx, workflow.RunRef{ID: nr.ID}); err != nil || r.Status != journal.RunQueued {
					t.Fatalf("%s cancelled %s statement %d: a run committed before the next read is not seen by it: %v", name, m, k, err)
				}
				last = nr.ID
				c.settle()
			}
		}
	}
}

// moment is when, at a statement, the ctx of its read ends.
type moment string

const (
	beforeIt moment = "before"
	inIt     moment = "inside"        // the driver hears of it while the statement finds its first row
	atItsEnd moment = "at the end of" // it heard, and did not stop the statement in time
	atARow   moment = "at the first row of"
	afterIt  moment = "after"
)

// moments are those the driver can meet: since v1.41.0 it drops no rows it found,
// and later versions wait for their own interrupt, so none is ever late.
func moments(t *testing.T) []moment {
	all := []moment{beforeIt, inIt, atARow, afterIt}
	info, _ := debug.ReadBuildInfo()
	i := slices.IndexFunc(info.Deps, func(m *debug.Module) bool { return m.Path == "modernc.org/sqlite" })
	if i < 0 {
		t.Fatal("the version of the driver is not known")
	}
	var minor int
	if _, err := fmt.Sscanf(info.Deps[i].Version, "v1.%d.", &minor); err != nil {
		t.Fatal(err)
	}
	if minor < 41 {
		return append(all, atItsEnd)
	}
	t.Logf("modernc.org/sqlite %s: no interrupt comes late", info.Deps[i].Version)
	return all
}

// cutter ends a ctx at a moment of the at-th statement sent since arm; a BEGIN
// and the end of a transaction count as one each.
type cutter struct {
	at, n  int
	when   moment
	cancel func()
	held   []sync.Locker // connections whose interrupt has not come through yet
}

func (c *cutter) arm(at int, when moment, cancel func()) {
	c.at, c.n, c.when, c.cancel = at, 0, when, cancel
}

// off stops it, and says whether it never came to its statement.
func (c *cutter) off() (missed bool) {
	missed = c.n < c.at
	c.at = 0
	return missed
}

// settle lets the interrupts through that atItsEnd kept back.
func (c *cutter) settle() {
	for _, l := range c.held {
		l.Unlock()
	}
	c.held = nil
}

// next counts a statement; true: it is the one.
func (c *cutter) next() bool {
	c.n++
	return c.at != 0 && c.n == c.at
}

// around runs a statement that answers no rows, with the cut at either side.
func (c *cutter) around(do func() error) error {
	hit := c.next()
	if hit && c.when == beforeIt {
		c.cancel()
	}
	err := do()
	if hit && c.when != beforeIt {
		c.cancel()
	}
	return err
}

type cutConnector struct {
	d   driver.Driver
	dsn string
	c   *cutter
}

func (c cutConnector) Driver() driver.Driver { return c.d }
func (c cutConnector) Connect(context.Context) (driver.Conn, error) {
	registerCutHere()
	conn, err := c.d.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &cutConn{conn.(sqliteConn), c.c}, nil
}

// sqliteConn is what database/sql uses of a connection of the driver.
type sqliteConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ExecerContext
	driver.QueryerContext
	driver.SessionResetter
	driver.Validator
}

type cutConn struct {
	sqliteConn
	c *cutter
}

func (c *cutConn) BeginTx(ctx context.Context, o driver.TxOptions) (tx driver.Tx, err error) {
	err = c.c.around(func() (err error) { tx, err = c.sqliteConn.BeginTx(ctx, o); return err })
	return cutTx{tx, c.c}, err
}

func (c *cutConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (r driver.Result, err error) {
	err = c.c.around(func() (err error) { r, err = c.sqliteConn.ExecContext(ctx, q, args); return err })
	return r, err
}

func (c *cutConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if !c.c.next() {
		return c.sqliteConn.QueryContext(ctx, q, args)
	}
	switch c.c.when {
	case beforeIt:
		c.c.cancel()
	case inIt:
		return c.cutInside(ctx, q, args, c.c.cancel)
	case atItsEnd:
		return c.cutUnheard(ctx, q, args)
	}
	rows, err := c.sqliteConn.QueryContext(ctx, q, args)
	switch {
	case err != nil:
	case c.c.when == atARow:
		rows = &cutAtRow{rows, sync.OnceFunc(c.c.cancel)}
	case c.c.when == afterIt:
		c.c.cancel()
	}
	return rows, err
}

// cutInside runs q with cut called by the statement itself, before its first row.
func (c *cutConn) cutInside(ctx context.Context, q string, args []driver.NamedValue, cut func()) (driver.Rows, error) {
	cutHere.Store(&cut)
	return c.sqliteConn.QueryContext(ctx, "SELECT q.* FROM (SELECT cut_here() AS cut) AS c, ("+q+") AS q WHERE c.cut = 1", args)
}

// cutUnheard has the ctx end inside q, and keeps the interrupt of the driver
// from the statement until settle: the statement finds its row, though the
// driver has noted that it was cancelled. It may note it only after the row; the
// statement is sent again then, until it did.
func (c *cutConn) cutUnheard(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if ctx.Done() == nil { // nothing to hear
		return c.cutInside(ctx, q, args, c.c.cancel)
	}
	l := c.sqliteConn.(sync.Locker) // the driver interrupts a connection under its lock
	for {
		own, cancel := context.WithCancel(context.WithoutCancel(ctx))
		l.Lock()
		rows, err := c.cutInside(own, q, args, cancel)
		cancel()
		if err != nil {
			c.c.held = append(c.c.held, l)
			c.c.cancel()
			return nil, err
		}
		_ = rows.Close()
		l.Unlock()
	}
}

// cutHere is what cut_here() of a statement calls.
var cutHere atomic.Pointer[func()]

var registerCutHere = sync.OnceFunc(func() {
	sqlitedriver.MustRegisterScalarFunction("cut_here", 0, func(*sqlitedriver.FunctionContext, []driver.Value) (driver.Value, error) {
		(*cutHere.Load())()
		return int64(1), nil
	})
})

type cutTx struct {
	driver.Tx
	c *cutter
}

func (t cutTx) Commit() error   { return t.c.around(t.Tx.Commit) }
func (t cutTx) Rollback() error { return t.c.around(t.Tx.Rollback) }

// cutAtRow are rows that call cut before the first of them is read.
type cutAtRow struct {
	driver.Rows
	cut func()
}

func (r *cutAtRow) Next(dest []driver.Value) error { r.cut(); return r.Rows.Next(dest) }
