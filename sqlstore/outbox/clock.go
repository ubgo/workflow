package outbox

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/ubgo/workflow/internal/storable"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// nowSQL is the time as a SQL expression, in Unix nanoseconds, with its arguments:
// the database's clock, or WithClock's time as an argument.
func (o *Outbox) nowSQL() (string, []any) {
	if o.fixed != nil {
		return "?", []any{o.fixed.Now().UnixNano()}
	}
	return o.base.NowNanos(), nil
}

// laterSQL is the time d from now as a SQL expression, with its arguments: the last time
// that a column holds, when it would be after that.
func (o *Outbox) laterSQL(d time.Duration) (string, []any) {
	if o.fixed != nil {
		return "?", []any{storable.Later(o.fixed.Now().UnixNano(), d)}
	}
	now, last := o.base.NowNanos(), storable.Later(0, math.MaxInt64)
	return "CASE WHEN " + now + " < ? THEN " + now + " + ? ELSE ? END", []any{last - int64(d), int64(d), last}
}

// single runs one statement on the database of the outbox (dbx.DB.Single).
func (o *Outbox) single(ctx context.Context, fn func(ctx context.Context, db dbx.Conn) error) error {
	return o.base.Single(ctx, o.db, fn)
}

// read is single for a statement that changes nothing: fn may be called again (dbx.Fresh).
func (o *Outbox) read(ctx context.Context, fn func(ctx context.Context, db dbx.Conn) error) error {
	return dbx.Fresh(ctx, func() error { return o.single(ctx, fn) })
}

// exec runs one statement that changes rows, and returns how many.
func (o *Outbox) exec(ctx context.Context, q string, args ...any) (n int64, err error) {
	err = o.single(ctx, func(ctx context.Context, db dbx.Conn) error {
		res, err := db.ExecContext(ctx, q, args...)
		if err != nil {
			return err
		}
		n, err = res.RowsAffected()
		return err
	})
	return n, err
}

// now reads the time once, in Unix nanoseconds, for a statement that needs the
// same time in several places.
func (o *Outbox) now(ctx context.Context) (int64, error) {
	if o.fixed != nil {
		return o.fixed.Now().UnixNano(), nil
	}
	q, _ := o.nowSQL()
	var n int64
	err := o.read(ctx, func(ctx context.Context, db dbx.Conn) error { return db.QueryRowContext(ctx, "SELECT "+q).Scan(&n) })
	if err != nil {
		return 0, fmt.Errorf("outbox: read the database clock: %w", err)
	}
	return n, nil
}
