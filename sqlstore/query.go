package sqlstore

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
	"time"
)

// sql writes a statement for the store's engine: every "?" becomes "$n" on
// Postgres. Statements are fixed text with table names from name(), never
// a value, so no "?" appears inside a literal.
func (s *Store) sql(q string) string {
	if !s.pg() {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r == '?' {
			n++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

// name is the table of stem as a statement writes it: prefixed, and
// schema-qualified under WithSchema.
func (s *Store) name(stem string) string {
	if s.schema != "" {
		return s.schema + "." + s.prefix + stem
	}
	return s.prefix + stem
}

// forUpdate is the row lock a read for change takes: FOR UPDATE on
// Postgres; nothing on SQLite, where the transaction already holds the
// database's write lock (lockWrite).
func (s *Store) forUpdate() string {
	if s.pg() {
		return " FOR UPDATE"
	}
	return ""
}

// skipLocked is the lock of a read that takes rows no other write holds and
// passes over the rest: FOR UPDATE SKIP LOCKED on Postgres, nothing on SQLite.
func (s *Store) skipLocked() string {
	if s.pg() {
		return " FOR UPDATE SKIP LOCKED"
	}
	return ""
}

// pooled is the pool, or one connection of it.
type pooled interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// single runs one statement on the pool through the gate, in lane l, with the
// ctx it hands to fn. On SQLite only writes wait at the gate, and none of them
// is a single statement; the wait for a connection ends with the caller's ctx
// there, the statement does not (whole).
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

// query runs a read of many rows on the pool through the gate; scan reads one
// row.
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
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql(q), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// nanos is t as stored: Unix nanoseconds, 0 for the zero time.
func nanos(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

// fromNanos is the inverse of nanos.
func fromNanos(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

// boolInt is b as a 0 or 1 column.
func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// orNull is v, or NULL for its zero value.
func orNull[T comparable](v T) any {
	var zero T
	if v == zero {
		return nil
	}
	return v
}
