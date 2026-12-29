package outbox

import (
	"context"
	"fmt"
)

// nowSQL is the current time as Unix nanoseconds, written into a
// statement: the database's clock, or a placeholder bound to WithClock's
// time. Postgres reads clock_timestamp(), not now(), which is the
// transaction's start. SQLite's 'now' has millisecond steps and is the same
// for the whole statement.
func (o *Outbox) nowSQL() (string, []any) {
	if o.fixed != nil {
		return "?", []any{o.fixed.Now().UnixNano()}
	}
	if o.pg() {
		return "(CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000 AS BIGINT) * 1000)", nil
	}
	return "(CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) * 1000000)", nil
}

// now reads the current time as Unix nanoseconds: the database's clock,
// or WithClock's. A statement that needs one time in several places reads
// it once here and binds it.
func (o *Outbox) now(ctx context.Context) (int64, error) {
	if o.fixed != nil {
		return o.fixed.Now().UnixNano(), nil
	}
	q, _ := o.nowSQL()
	var n int64
	if err := o.db.QueryRowContext(o.whole(ctx), "SELECT "+q).Scan(&n); err != nil {
		return 0, fmt.Errorf("outbox: read the database clock: %w", err)
	}
	return n, nil
}
