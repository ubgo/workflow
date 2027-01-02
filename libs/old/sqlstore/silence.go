package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// silentFor is how long a transaction on Postgres may stand open with no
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
// A read holds no lock, but its snapshot keeps vacuum from every row that changed
// since. A transaction of the app's own keeps the app's setting. SQLite has no session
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

// allow gives the transaction the silence that the next statement needs, of size
// bytes; back sets silentFor again once it ran. Postgres counts the time in which a
// statement arrives as silence, so a big result on a slow line was cut, sent again
// from its start, and cut again.
func (x *sqlTx) allow(size int) (back func() error, err error) {
	set := func(d time.Duration) error {
		_, err := x.tx.ExecContext(x.ctx, "SELECT "+silenceIs(d))
		return err
	}
	none := func() error { return nil }
	if size < bigWrite || x.oneTry || !x.s.pg() {
		return none, nil
	}
	var left time.Duration
	if end, ok := x.ctx.Deadline(); ok {
		left = max(time.Until(end), 1)
	}
	d := silenceFor(size, left)
	if d == silentFor {
		return none, nil
	}
	return func() error { return set(silentFor) }, set(d)
}

// bigWriteError is that a big statement failed after took.
type bigWriteError struct {
	size int
	took time.Duration
	err  error
	// mayWait: it may have arrived and waited for the lock of another transaction.
	mayWait bool
}

func (e *bigWriteError) Error() string {
	return fmt.Sprintf("a write of %.1f MiB failed after %v: %v", float64(e.size)/mib, e.took, e.err)
}

func (e *bigWriteError) Unwrap() error { return e.err }

// failed is the error of a statement of size bytes that failed after took: one of a
// big statement names both.
func failed(size int, took time.Duration, err error) error {
	if size < bigWrite {
		return err
	}
	return &bigWriteError{size: size, took: took.Round(time.Millisecond), err: err}
}

// answersWithin bounds the question whether the database still answers.
const answersWithin = 2 * time.Second

// idleCut is the SQLSTATE with which Postgres ends a silent transaction.
const idleCut = "25P03"

// blamesSize reports whether the size of the statement is the likely reason that a
// write failed which worked for the time worked, with ended the end of its ctx. It is
// not when the statement had less than half of that time (the write waited for a lock,
// or its turn, before it), when it may have waited for a lock itself, or when the
// database refused it: then it had arrived.
func (e *bigWriteError) blamesSize(worked time.Duration, ended error) bool {
	if e.mayWait || errors.Is(ended, context.Canceled) || 2*e.took < worked {
		return false
	}
	var st interface{ SQLState() string }
	if errors.As(e.err, &st) {
		return st.SQLState() == idleCut
	}
	return e.took >= silentFor || errors.Is(ended, context.DeadlineExceeded)
}

// endOf is why ctx ended. One that was cancelled because a time of its caller was up has
// a context.DeadlineExceeded in its cause: the engine stops a pass so whose lease it
// could not renew, which is what happens while a big write holds the row of the run.
func endOf(ctx context.Context) error {
	if cause := context.Cause(ctx); errors.Is(cause, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return ctx.Err()
}

// judgeSlow marks the error of a transaction with journal.ErrTooSlow, and logs it, when
// the size of a statement is the reason (blamesSize) and the database answers on another
// connection. Without an answer it is an outage, and says nothing about the size. The
// transaction is over, so its connection is free. SQLite has no line to be slow: there
// is nothing to judge.
func (s *Store) judgeSlow(ctx context.Context, worked time.Duration, err error) error {
	var big *bigWriteError
	if !s.pg() || !errors.As(err, &big) || !big.blamesSize(worked, endOf(ctx)) {
		return err
	}
	ask, cancel := context.WithTimeout(context.WithoutCancel(ctx), answersWithin)
	defer cancel()
	var one int
	if dbx.Fresh(ask, func() error { return s.db.QueryRowContext(s.whole(ask), "SELECT 1").Scan(&one) }) != nil {
		return err
	}
	s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a big write did not reach the database in its time: "+
		"give the engine a longer Lease, or save a reference in place of the value",
		slog.Int("bytes", big.size), slog.Duration("took", big.took), slog.Any("error", big.err))
	return fmt.Errorf("%w: %w", journal.ErrTooSlow, err)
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
