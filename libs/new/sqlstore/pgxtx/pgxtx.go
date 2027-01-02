package pgxtx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Querier is what Run needs of a transaction. A pgx.Tx is one. So are a *pgx.Conn and a
// connection of a pgxpool, for an app that sends BEGIN and COMMIT itself.
type Querier interface {
	// Exec runs a statement that returns no rows.
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	// Query runs a statement and gives its rows.
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// ErrUnsupported is returned for what the *sql.Tx of Run cannot do: prepare a statement,
// begin a transaction, or read a column whose type database/sql has no value for.
var ErrUnsupported = errors.New("pgxtx: not supported on a pgx transaction view")

// Run calls fn with a *sql.Tx whose statements run on tx, and returns fn's error. It does
// not commit or roll back tx, and a Commit or Rollback of the *sql.Tx does nothing: that
// is the app's, on tx. The *sql.Tx is good only until fn returns.
func Run(ctx context.Context, tx Querier, fn func(*sql.Tx) error) error {
	if tx == nil || fn == nil {
		return errors.New("pgxtx: Run needs a transaction and a function")
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("pgxtx: open the view: %w", err)
	}
	db := sql.OpenDB(connector{q: tx})
	// This closes the pool that was made for this call and does not touch tx, so
	// an error would tell the caller nothing.
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	// database/sql rolls a transaction back when the ctx it began with ends, and
	// sends nothing on it after that. A rollback of the view does not reach tx, so
	// what a failed call of fn wrote would stay, with no way to take it back. Each
	// statement has the ctx its caller gives it.
	stx, err := db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return fmt.Errorf("pgxtx: open the view: %w", err)
	}
	ferr := fn(stx)
	// This gives the one connection back to that pool, so that it can close. It
	// does not reach tx.
	_ = stx.Rollback()
	return ferr
}

// connector gives the pool its one connection, which is q.
type connector struct{ q Querier }

func (c connector) Connect(context.Context) (driver.Conn, error) { return &conn{q: c.q}, nil }
func (c connector) Driver() driver.Driver                        { return drv{} }

// drv is there because a driver.Connector must name a driver. It opens nothing.
type drv struct{}

func (drv) Open(string) (driver.Conn, error) { return nil, ErrUnsupported }

// conn is a database/sql connection whose statements run on q.
type conn struct {
	q    Querier
	open bool
}

var (
	_ driver.ExecerContext                  = (*conn)(nil)
	_ driver.QueryerContext                 = (*conn)(nil)
	_ driver.ConnBeginTx                    = (*conn)(nil)
	_ driver.NamedValueChecker              = (*conn)(nil)
	_ driver.Conn                           = (*conn)(nil)
	_ driver.Rows                           = (*rows)(nil)
	_ driver.RowsColumnTypeDatabaseTypeName = (*rows)(nil)
)

func (c *conn) Prepare(string) (driver.Stmt, error) { return nil, ErrUnsupported }
func (c *conn) Close() error                        { return nil }
func (c *conn) Begin() (driver.Tx, error)           { return c.BeginTx(context.Background(), driver.TxOptions{}) }

// BeginTx marks the connection as in a transaction; the transaction itself is the app's. A
// second one before the first has ended is ErrUnsupported.
func (c *conn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	if c.open {
		return nil, ErrUnsupported
	}
	c.open = true
	return view{c: c}, nil
}

// CheckNamedValue lets every argument through to pgx, which takes more types than
// database/sql would.
func (c *conn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	tag, err := c.q.Exec(ctx, query, values(args)...)
	if err != nil {
		return nil, err
	}
	return driver.RowsAffected(tag.RowsAffected()), nil
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	r, err := c.q.Query(ctx, query, values(args)...)
	if err != nil {
		return nil, err
	}
	return &rows{r: r}, nil
}

// view is the transaction database/sql sees. Its end does not end the app's.
type view struct{ c *conn }

func (v view) Commit() error { v.c.open = false; return nil }

func (v view) Rollback() error { v.c.open = false; return nil }

func values(args []driver.NamedValue) []any {
	out := make([]any, len(args))
	for i, a := range args {
		out[i] = a.Value
	}
	return out
}

// rows gives the rows of pgx to database/sql.
type rows struct{ r pgx.Rows }

func (r *rows) Columns() []string {
	fds := r.r.FieldDescriptions()
	out := make([]string, len(fds))
	for i, fd := range fds {
		out[i] = fd.Name
	}
	return out
}

func (r *rows) ColumnTypeDatabaseTypeName(i int) string {
	return fmt.Sprint(r.r.FieldDescriptions()[i].DataTypeOID)
}

func (r *rows) Close() error {
	r.r.Close()
	return r.r.Err()
}

// Next puts the next row into dest. pgx decodes each value, and toDriver makes of it a type
// that database/sql knows.
func (r *rows) Next(dest []driver.Value) error {
	if !r.r.Next() {
		if err := r.r.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	vals, err := r.r.Values()
	if err != nil {
		return err
	}
	for i := range dest {
		v, err := toDriver(vals[i])
		if err != nil {
			return fmt.Errorf("pgxtx: column %d: %w", i, err)
		}
		dest[i] = v
	}
	return nil
}

// toDriver is a value of pgx as a driver.Value: small numbers become int64 or float64, and
// a driver.Valuer (a numeric, an interval) gives its own. Any other type is
// ErrUnsupported.
func toDriver(v any) (driver.Value, error) {
	switch x := v.(type) {
	case int8:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case float32:
		return float64(x), nil
	case driver.Valuer:
		return x.Value()
	}
	if driver.IsValue(v) {
		return v, nil
	}
	return nil, fmt.Errorf("%w: a value of type %T", ErrUnsupported, v)
}
