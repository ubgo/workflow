package enginetest_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/ubgo/sqlb"
	"github.com/ubgo/sqlb/pg"
	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// errDatabase is what a broken database answers: nothing the store may try again.
var errDatabase = errors.New("the database went away")

// The ways a statement breaks.
const (
	notRun   = "not run"    // the statement never reached the database
	cutShort = "cut short"  // a query's rows end with an error before the first one
	oneRow   = "one row"    // and after the first one
	lostWord = "lost reply" // it ran, and its answer was lost
)

// faults breaks the at-th statement (from 1) of every connection opened through
// it, counted from arm; a commit counts as one.
type faults struct {
	mu    sync.Mutex
	at, n int
	how   string
	hit   string                                   // the statement that broke
	every func(what string)                        // called before each statement, armed or not
	do    func()                                   // called just before the at-th statement, which then does not break
	seen  func(q string, args []driver.NamedValue) // called with each query, armed or not
}

func (f *faults) arm(at int, how string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at, f.n, f.how, f.hit, f.do = at, 0, how, "", nil
}

// before has do called just before the at-th statement: that one runs unbroken.
func (f *faults) before(at int, do func()) {
	f.arm(at, "")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.do = do
}

// off stops it, and says which statement broke.
func (f *faults) off() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.at = 0
	return f.hit
}

// next counts a statement, and answers how it breaks, if it does.
func (f *faults) next(what string) string {
	if f.every != nil {
		f.every(what)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.at == 0 {
		return ""
	}
	if f.n++; f.n != f.at {
		return ""
	}
	f.hit = what
	if f.do != nil {
		f.do()
	}
	return f.how
}

// openFaulty opens the store at loc over a driver that breaks as f says. The
// tables are there already.
func openFaulty(t *testing.T, e enginetest.Engine, healthy *sqlstore.Store, dsn, prefix string, f *faults) *sqlstore.Store {
	t.Helper()
	db := sql.OpenDB(faultConnector{healthy.DB().Driver(), dsn, f})
	t.Cleanup(func() { _ = db.Close() })
	var d sqlb.Dialect = sqlite.Dialect{}
	var opts []sqlstore.Option
	if e.Name == "postgres" {
		d, opts = pg.Dialect{}, append(opts, sqlstore.WithTablePrefix(prefix))
	}
	s, err := sqlstore.Open(db, d, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type faultConnector struct {
	d   driver.Driver
	dsn string
	f   *faults
}

func (c faultConnector) Driver() driver.Driver { return c.d }

func (c faultConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.d.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &faultConn{conn, c.f}, nil
}

type faultConn struct {
	driver.Conn
	f *faults
}

func (c *faultConn) CheckNamedValue(v *driver.NamedValue) error {
	if in, ok := c.Conn.(driver.NamedValueChecker); ok {
		return in.CheckNamedValue(v)
	}
	return driver.ErrSkip
}

func (c *faultConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	if c.f.next("BEGIN") != "" { // a transaction that began and is not known to have is the pool's to close
		return nil, errDatabase
	}
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, o)
	if err != nil {
		return nil, err
	}
	return &faultTx{tx, c.f}, nil
}

func (c *faultConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	how := c.f.next(q)
	if how == notRun {
		return nil, errDatabase
	}
	r, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, q, args)
	if how != "" && err == nil {
		return nil, errDatabase
	}
	return r, err
}

func (c *faultConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if c.f.seen != nil {
		c.f.seen(q, args)
	}
	how := c.f.next(q)
	if how == notRun {
		return nil, errDatabase
	}
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, q, args)
	if err != nil {
		return nil, err
	}
	switch how {
	case cutShort, lostWord:
		return &cutRows{rows, 0}, nil
	case oneRow:
		return &cutRows{rows, 1}, nil
	}
	return rows, nil
}

type faultTx struct {
	driver.Tx
	f *faults
}

func (t *faultTx) Commit() error {
	switch t.f.next("COMMIT") {
	case "":
		return t.Tx.Commit()
	case lostWord:
		if err := t.Tx.Commit(); err != nil {
			return err
		}
	default:
		_ = t.Tx.Rollback()
	}
	return errDatabase
}

// cutRows are rows that end with an error after left more of them.
type cutRows struct {
	driver.Rows
	left int
}

func (r *cutRows) Next(dest []driver.Value) error {
	if r.left == 0 {
		return errDatabase
	}
	r.left--
	if err := r.Rows.Next(dest); err != nil {
		if errors.Is(err, io.EOF) { // it had fewer: the connection breaks where the end would be
			return errDatabase
		}
		return err
	}
	return nil
}

// before runs fn just before the first query that has part in it and arg among
// its arguments, or before every such query.
type before struct {
	part, arg string
	fn        func()
	every     bool
	once      sync.Once
}

func (b *before) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if b.fn != nil && strings.Contains(d.SQL, b.part) && slices.Contains(d.Args, any(b.arg)) {
		if b.every {
			b.fn()
		} else {
			b.once.Do(b.fn)
		}
	}
	return ctx
}

func (*before) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// tracedDB is a pool of the test database whose statements tr sees.
func tracedDB(t *testing.T, tr pgx.QueryTracer) *sql.DB {
	t.Helper()
	cfg, err := pgx.ParseConfig(os.Getenv(enginetest.EnvPostgres))
	if err != nil {
		t.Fatal("the test database's address cannot be read") // the error may hold it
	}
	cfg.Tracer = tr
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = db.Close() })
	return db
}
