package outbox

import (
	"context"
	"fmt"
)

// nowSQL is the time as a SQL expression, in Unix nanoseconds, with its arguments:
// the database's clock, or WithClock's time as an argument.
func (o *Outbox) nowSQL() (string, []any) {
	if o.fixed != nil {
		return "?", []any{o.fixed.Now().UnixNano()}
	}
	return o.base.NowNanos(), nil
}

// now reads the time once, in Unix nanoseconds, for a statement that needs the
// same time in several places.
func (o *Outbox) now(ctx context.Context) (int64, error) {
	if o.fixed != nil {
		return o.fixed.Now().UnixNano(), nil
	}
	q, _ := o.nowSQL()
	var n int64
	if err := o.db.QueryRowContext(o.base.Whole(ctx), "SELECT "+q).Scan(&n); err != nil {
		return 0, fmt.Errorf("outbox: read the database clock: %w", err)
	}
	return n, nil
}
