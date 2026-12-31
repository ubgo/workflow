package sqlstore

import (
	"context"
	"database/sql"
	"time"

	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// sql writes a statement for the store's engine: "{runs}" becomes the name of that table,
// and "?" becomes "$n" on Postgres. Values are always arguments, so neither stands inside
// a literal. A statement that went through here before comes out the same.
func (s *Store) sql(q string) string { return s.base.SQL(q) }

// exec runs a statement of the transaction and returns how many rows it changed.
func (x *sqlTx) exec(q string, args ...any) (int64, error) {
	size := sizeOf(args)
	back, err := x.allow(size)
	if err != nil {
		return 0, err
	}
	begun := time.Now()
	res, err := x.tx.ExecContext(x.ctx, x.s.sql(q), args...)
	if err != nil {
		return 0, failed(size, time.Since(begun), err)
	}
	if err := back(); err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// queryRow runs a query of the transaction that reads one row.
func (x *sqlTx) queryRow(q string, args ...any) *sql.Row {
	return x.tx.QueryRowContext(x.ctx, x.s.sql(q), args...)
}

// queryRows runs a query of the transaction that reads many rows. The caller closes them;
// queryAll does that too.
func (x *sqlTx) queryRows(q string, args ...any) (*sql.Rows, error) {
	return x.tx.QueryContext(x.ctx, x.s.sql(q), args...)
}

// scanner is one row to read: a *sql.Row, or a *sql.Rows at one of its rows.
type scanner interface{ Scan(...any) error }

// queryAll runs a query of the transaction and reads each row with scan.
func queryAll[T any](x *sqlTx, scan func(scanner) (T, error), q string, args ...any) ([]T, error) {
	rows, err := x.queryRows(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// scanOne reads the only column of a row.
func scanOne[T any](sc scanner) (v T, err error) {
	err = sc.Scan(&v)
	return v, err
}

// name is the table of stem as a statement writes it, with the prefix and the schema.
func (s *Store) name(stem string) string { return s.base.Name(stem) }

// forUpdate is the lock of a read for change on Postgres. It is empty on SQLite, where the
// transaction has the write lock of the whole file already (lockWrite).
func (s *Store) forUpdate() string {
	if s.pg() {
		return " FOR UPDATE"
	}
	return ""
}

// skipLocked is the lock of a read that takes the rows no other write holds and passes over
// the rest. It is empty on SQLite.
func (s *Store) skipLocked() string { return s.base.SkipLocked() }

// pooled is the pool, or one connection of it.
type pooled interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// single runs one statement through the gate, in lane l, with the ctx it hands to fn. On
// SQLite only writes wait at the gate, and none is a single statement: ctx ends the wait
// for a connection there, not the statement (whole).
func (s *Store) single(ctx context.Context, l lane, fn func(ctx context.Context, q pooled) error) error {
	if !s.pg() {
		conn, err := s.db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		return fn(s.whole(ctx), conn)
	}
	if err := s.gate.enter(ctx, l); err != nil {
		return err
	}
	defer s.gate.leave()
	return fn(ctx, s.db)
}

// query runs a read of many rows through the gate; scan reads one row.
func (s *Store) query(ctx context.Context, q string, args []any, scan func(*sql.Rows) error) error {
	return s.single(ctx, laneWork, func(ctx context.Context, p pooled) error {
		rows, err := p.QueryContext(ctx, s.sql(q), args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			if err := scan(rows); err != nil {
				return err
			}
		}
		return rows.Err()
	})
}

// strings runs a query of one text column.
func (x *sqlTx) strings(q string, args ...any) ([]string, error) {
	return queryAll(x, scanOne[string], q, args...)
}

// nanos is t as a column holds it: Unix nanoseconds, 0 for the zero time.
func nanos(t time.Time) int64 { return dbx.Nanos(t) }

// fromNanos is the inverse of nanos.
func fromNanos(n int64) time.Time { return dbx.FromNanos(n) }

// boolInt is b as a column holds it: 1 or 0.
func boolInt(b bool) int64 { return dbx.BoolInt(b) }

// orNull is v, or NULL for its zero value.
func orNull[T comparable](v T) any {
	var zero T
	if v == zero {
		return nil
	}
	return v
}
