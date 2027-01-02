package dbx

import (
	"time"

	"github.com/ubgo/workflow/internal/storable"
)

// The time of the database is read in a statement, never taken from the process:
// the processes that share the tables may have clocks that differ. On Postgres it
// is clock_timestamp(), the time now; now() is when the transaction began. A
// SQLite file is on one machine, whose clock it reads, in steps of a millisecond,
// and the same for the whole statement.
//
// The two forms below round SQLite's time differently, so one table is written
// and compared with one of them only: the store's with NowMicros, the outbox's
// with NowNanos.

// NowMicros is the database's time as a SQL expression: Unix microseconds.
func (db DB) NowMicros() string {
	if db.PG() {
		return "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000 AS BIGINT)"
	}
	return "CAST((julianday('now') - 2440587.5) * 86400000000.0 AS INTEGER)"
}

// NowNanos is the database's time as a SQL expression: Unix nanoseconds, in
// steps of a microsecond on Postgres and of a millisecond on SQLite.
func (db DB) NowNanos() string {
	if db.PG() {
		return "(" + db.NowMicros() + " * 1000)"
	}
	return "(CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER) * 1000000)"
}

// Nanos is t as a column holds it: Unix nanoseconds, 0 for the zero time, and the last
// time that fits for a later one.
func Nanos(t time.Time) int64 { return storable.Nanos(t) }

// FromNanos is the inverse of Nanos, in UTC.
func FromNanos(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n).UTC()
}

// BoolInt is b as a column holds it: 1 or 0.
func BoolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
