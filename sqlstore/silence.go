package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strconv"
	"time"
)

// silentFor is how long a write transaction on Postgres may stand open with no
// statement running: far longer than the work between two of its statements, and
// than a small statement needs to be sent.
const silentFor = 10 * time.Second

// A statement whose arguments take bigWrite bytes or more may be silent for longer
// than silentFor: slowLine more for each MiB, which is a line of about 35 KB a
// second, and never past the end of its ctx.
const (
	mib      = 1 << 20
	bigWrite = mib
	slowLine = 30 * time.Second
)

// silenceIs is the setting of Postgres that ends a silent transaction, as an
// expression of a SELECT that sets it for the rest of the transaction.
func silenceIs(d time.Duration) string {
	return "set_config('idle_in_transaction_session_timeout', '" + strconv.FormatInt(d.Milliseconds(), 10) + "', true)"
}

// endWhenSilent makes Postgres end the transaction, and its session, once the
// client has sent nothing for silentFor. A worker that stops dead inside a write
// (a suspended machine, a lost network) looks alive to Postgres, for hours when
// the peer is gone, and its row locks would hide its run from every claim long
// after the lease; stopped in the first step of a claim, it would hold up every
// claim of the flow. A statement that runs or waits for a lock is not silence, but
// one that is still on its way to the server is: a big one gets more time (allow).
// A transaction of the app's own keeps the app's setting. SQLite has no session
// to end: a process stopped inside a write holds the file's one write lock.
// The same statement sets serialPlans.
func (s *Store) endWhenSilent(ctx context.Context, tx *sql.Tx) error {
	if !s.pg() {
		return nil
	}
	_, err := tx.ExecContext(ctx, "SELECT "+silenceIs(silentFor)+", "+serialPlans)
	return err
}

// silenceFor is how long a transaction may be silent that sends size bytes in one
// statement and has left until its ctx ends (0: it has no end).
func silenceFor(size int, left time.Duration) time.Duration {
	if size < bigWrite {
		return silentFor
	}
	d := silentFor + time.Duration(float64(slowLine)*float64(size)/mib)
	if left > 0 {
		d = min(d, left)
	}
	return max(d, silentFor)
}

// allow gives the rest of the transaction the silence that a statement of size
// bytes needs. Postgres counts the time in which a statement arrives as silence, so
// a big result on a slow line was cut, sent again from its start, and cut again.
func (x *sqlTx) allow(size int) error {
	if size < bigWrite || x.oneTry || !x.s.pg() {
		return nil
	}
	var left time.Duration
	if end, ok := x.ctx.Deadline(); ok {
		left = max(time.Until(end), 1)
	}
	d := silenceFor(size, left)
	if d <= max(x.quiet, silentFor) {
		return nil
	}
	if _, err := x.tx.ExecContext(x.ctx, "SELECT "+silenceIs(d)); err != nil {
		return err
	}
	x.quiet = d
	return nil
}

// tooSlow is the error of a big statement that failed after took, with its size and
// that time. One that took longer than a small write may be silent is logged too:
// its worker may have lost the run by then, and nobody else would hear why.
func (x *sqlTx) tooSlow(size int, took time.Duration, err error) error {
	if size < bigWrite {
		return err
	}
	took = took.Round(time.Millisecond)
	if took >= silentFor {
		x.s.log.LogAttrs(x.ctx, slog.LevelWarn, "sqlstore: a big write did not reach the database in its time: "+
			"give the engine a longer Lease, or save a reference in place of the value",
			slog.Int("bytes", size), slog.Duration("took", took), slog.Any("error", err))
	}
	return fmt.Errorf("a write of %.1f MiB failed after %v: %w", float64(size)/mib, took, err)
}

// sizeOf is about how many bytes the arguments of a statement take.
func sizeOf(args []any) (n int) {
	for _, a := range args {
		switch v := a.(type) {
		case []byte:
			n += len(v)
		case string:
			n += len(v)
		}
	}
	return n
}
