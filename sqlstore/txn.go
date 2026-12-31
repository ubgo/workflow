package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow/journal"
)

// sqlTx is one transaction of the store and the runs it read for change.
type sqlTx struct {
	ctx   context.Context
	s     *Store
	tx    *sql.Tx
	runs  map[journal.RunID]*journal.RunState
	rows  map[journal.RunID]*rowMeta
	order []journal.RunID
	// peeks: a run found below one this transaction read is read without a lock
	// when it was not locked ahead (locked), since a lock taken down the tree is
	// out of order (design 6.5). So is one above top, the parent the write goes up
	// to: it is only asked about, and may be busy. A write that changes such a run is run again,
	// with it locked first (relockError). Only for a write that can be.
	peeks  bool
	below  map[journal.RunID]bool // the runs to read so: children of the ones it read, ended generations' too, and runs above top
	top    map[journal.RunID]bool
	locked map[journal.RunID]bool
	relock []journal.RunID  // the ones read without a lock that it changed
	trees  []journal.RunID  // the ones it locked with their live subtree
	held   []journal.RunID  // the ones it locked as it read them
	wake   map[string]bool  // limit keys whose free slots or waiters this write changed; true: one may be offered too many (offer)
	given  map[string]int64 // slots this write gave back whose key does not count them yet (takeCount)
	due    bool             // the write made a run claimable now, or ended one: notify at commit
	// readOnly: a read (Snapshot, Input, View) in a transaction of its own
	// that locks nothing, writes nothing and is rolled back.
	readOnly bool
	// skip are runs this transaction read as ended, or asked to cancel: a cancel
	// that goes over all children of a run neither loads nor locks them.
	skip map[journal.RunID]bool
	// ahead are the runs readAhead read. together: writeRow keeps its updates in
	// rowsLeft, which flushRows writes at the end of saveFrom.
	ahead    map[journal.RunID]*aheadRow
	together bool
	rowsLeft []rowVals
	sizeLeft int // bytes of state in rowsLeft
	// at is the database's time for this transaction, read once by now.
	at time.Time
	// pausesHeld: it has the pause lock, shared. start is what openStart read.
	pausesHeld bool
	start      *startRead
}

func newTx(ctx context.Context, s *Store, tx *sql.Tx) *sqlTx {
	return &sqlTx{ctx: ctx, s: s, tx: tx, runs: map[journal.RunID]*journal.RunState{}, rows: map[journal.RunID]*rowMeta{}, wake: map[string]bool{}, given: map[string]int64{},
		below: map[journal.RunID]bool{}, top: map[journal.RunID]bool{}, locked: map[journal.RunID]bool{}}
}

// table is the journal.Table of a Store: each Update one transaction that
// locks the run rows it reads, or the transaction its ctx already carries.
type table struct{ s *Store }

// Update implements journal.Table.
func (t *table) Update(ctx context.Context, fn func(journal.Tx) error) error {
	if _, in := ctx.Value(txKey{t.s}).(*sqlTx); !in && ctx.Value(readKey{}) != nil {
		return t.s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error { return fn(x) })
	}
	return t.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		if err := fn(x); err != nil {
			return err
		}
		if host, ok := ctx.Value(hostKey{}).(time.Time); ok {
			now, err := x.now()
			if err != nil {
				return err
			}
			x.passEnds(host, now)
		}
		return nil
	})
}

// txKey carries a store's open transaction in a ctx, so a journal write
// made inside a backend call (a settle that also gives limit slots back)
// joins that call's transaction instead of opening its own.
type txKey struct{ s *Store }

// readKey marks a ctx whose journal call only reads (Backend.Snapshot,
// Input, View): its Update runs in a read-only transaction.
type readKey struct{}

// reading is ctx for a journal call that only reads.
func reading(ctx context.Context) context.Context { return context.WithValue(ctx, readKey{}, true) }

// forUpdate is the row lock of a read for change; a read-only transaction
// locks nothing.
func (x *sqlTx) forUpdate() string {
	if x.readOnly {
		return ""
	}
	return x.s.forUpdate()
}

// inTx runs fn in a transaction, saves every run fn read or created, and
// commits; a transaction the database aborts for contention runs again. A
// ctx that already carries one of this store's transactions runs fn in it,
// and the outer call saves and commits.
func (s *Store) inTx(ctx context.Context, fn func(ctx context.Context, x *sqlTx) error) error {
	return s.inTxLane(ctx, laneWork, fn)
}

// inTxLane is inTx for a transaction that waits in lane l (gate).
func (s *Store) inTxLane(ctx context.Context, l lane, fn func(ctx context.Context, x *sqlTx) error) error {
	if x, ok := ctx.Value(txKey{s}).(*sqlTx); ok {
		return fn(ctx, x)
	}
	if err := s.syncClock(ctx, l); err != nil {
		return err
	}
	return s.again(ctx, l, retryable, fn)
}

// inTxKeyed is inTx for a write that inserts keyed runs: a unique key that
// refuses one also runs it again, and the second run finds the run that
// won the key.
func (s *Store) inTxKeyed(ctx context.Context, fn func(ctx context.Context, x *sqlTx) error) error {
	return s.inTxKeyedLane(ctx, laneWork, fn)
}

// inTxKeyedLane is inTxKeyed for a transaction that waits in lane l (gate).
func (s *Store) inTxKeyedLane(ctx context.Context, l lane, fn func(ctx context.Context, x *sqlTx) error) error {
	if x, ok := ctx.Value(txKey{s}).(*sqlTx); ok {
		return fn(ctx, x)
	}
	if err := s.syncClock(ctx, l); err != nil {
		return err
	}
	return s.again(ctx, l, func(err error) bool { return retryable(err) || uniqueViolation(err) }, fn)
}

// again runs a transaction until it is through or fails for a reason of its own.
// The runs a try read without a lock and must not are locked first in the next, in
// one walk with all it did lock: any of them may be deeper than another.
func (s *Store) again(ctx context.Context, l lane, may func(error) bool, fn func(ctx context.Context, x *sqlTx) error) error {
	var trees, alone []journal.RunID
	return retry(ctx, may, func() error {
		var try *sqlTx
		err := s.once(ctx, l, func(ctx context.Context, x *sqlTx) error {
			try = x
			if err := x.lockFirst(trees, alone); err != nil {
				return err
			}
			return fn(ctx, x)
		})
		var re *relockError
		if errors.As(err, &re) {
			trees = append(append(trees, re.ids...), try.trees...)
			alone = append(append(alone, re.moved...), try.held...)
		}
		return err
	})
}

// once is one try of inTx, in lane l of the gate.
//
// On SQLite a transaction, once begun, is not cut short by its caller's
// ctx: the driver stops a statement on a cancel by interrupting the
// connection, and a connection interrupted inside a write transaction has
// been seen to keep the database's write lock after it was given back, so
// every later write waited for the busy timeout and failed. The
// transaction is short; a ctx cancelled before it begins still stops it,
// its waits at the gate and for a connection included, and its deadline still bounds the wait for
// the write lock (lockWrite), so a lease renewal never waits past the fence
// its caller set.
func (s *Store) once(ctx context.Context, l lane, fn func(ctx context.Context, x *sqlTx) error) (err error) {
	// In until it has committed or rolled back: the rollback is deferred later, so it runs first.
	if err := s.gate.enter(ctx, l); err != nil {
		return err
	}
	defer s.gate.leave()
	deadline, _ := ctx.Deadline()
	tx, release, err := s.begin(ctx)
	if err != nil {
		return err
	}
	done := false // set by a commit alone: a panic in fn also rolls back, and goes on
	defer func() {
		if !done {
			err = errors.Join(err, ignoreDone(tx.Rollback()))
		}
		release(!done)
		err = cutShort(ctx, err)
	}()
	ctx = s.whole(ctx)
	if err := s.lockWriteBy(ctx, tx, deadline); err != nil {
		return err
	}
	if err := s.endWhenSilent(ctx, tx); err != nil {
		return err
	}
	x := newTx(ctx, s, tx)
	if err = fn(context.WithValue(ctx, txKey{s}, x), x); err == nil {
		err = x.save()
	}
	if err := x.asOne(err); err != nil {
		return err
	}
	if err := x.notifyDue(); err != nil {
		return err
	}
	err = tx.Commit()
	done = err == nil
	return err
}

// read runs fn in a transaction that sees one snapshot of the database
// (repeatable read on Postgres; a SQLite read transaction is one snapshot),
// takes no lock, waits in lane l (gate) and is rolled back: a read never waits for a writer, never
// blocks one, and never rewrites a row.
func (s *Store) read(ctx context.Context, l lane, fn func(ctx context.Context, x *sqlTx) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	var opts *sql.TxOptions
	if s.pg() {
		if err := s.gate.enter(ctx, l); err != nil { // a SQLite read takes no lock the gate guards
			return err
		}
		defer s.gate.leave()
		opts = &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx = s.whole(ctx) // as once: a SQLite transaction is never cut short
	tx, err := conn.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	x := newTx(ctx, s, tx)
	x.readOnly = true
	defer func() { // also when fn panics
		if rb := ignoreDone(tx.Rollback()); err == nil {
			err = rb
		}
		err = cutShort(ctx, err)
	}()
	if s.pg() {
		if _, err := tx.ExecContext(ctx, "SELECT "+serialPlans); err != nil {
			return err
		}
	}
	return fn(ctx, x)
}

// serialPlans turns parallel plans off for the rest of a Postgres transaction.
// The store reads few rows, and such a plan leaves shared memory taken for as long
// as its connection lives: with the 64 MB a container has by default, some fifty
// of them made Postgres refuse an admission (53100). A transaction of the app's
// own, and a read of one statement, keep the server's setting.
const serialPlans = "set_config('max_parallel_workers_per_gather', '0', true)"

// cutShort names the caller's ctx as the reason of a transaction that ended
// under a statement: database/sql rolls it back when the ctx ends, and the next
// statement then only hears that it is over, or that its connection is gone.
func cutShort(ctx context.Context, err error) error {
	if ctx.Err() != nil && (errors.Is(err, sql.ErrTxDone) || errors.Is(err, driver.ErrBadConn)) {
		return fmt.Errorf("%w: %w", ctx.Err(), err)
	}
	return err
}

// silentFor is how long a write transaction on Postgres may stand open with no
// statement running: far longer than the work between two of its statements.
const silentFor = "10s"

// endWhenSilent makes Postgres end the transaction, and its session, once the
// client has sent nothing for silentFor. A worker that stops dead inside a write
// (a suspended machine, a lost network) looks alive to Postgres, for hours when
// the peer is gone, and its row locks would hide its run from every claim long
// after the lease; stopped in the first step of a claim, it would hold up every
// claim of the flow. A statement that runs or waits for a lock is not silence.
// A transaction of the app's own keeps the app's setting. SQLite has no session
// to end: a process stopped inside a write holds the file's one write lock.
// The same statement sets serialPlans.
func (s *Store) endWhenSilent(ctx context.Context, tx *sql.Tx) error {
	if !s.pg() {
		return nil
	}
	_, err := tx.ExecContext(ctx, "SELECT set_config('idle_in_transaction_session_timeout', '"+silentFor+"', true), "+serialPlans)
	return err
}

// notifyDue sends the store's wake notification when the write made a run
// claimable now or ended one. Postgres holds it until the commit and drops it on a
// rollback, so a listener never hears of work it cannot see.
func (x *sqlTx) notifyDue() error {
	if !x.due || !x.s.notify {
		return nil
	}
	x.due = false
	_, err := x.tx.ExecContext(x.ctx, "SELECT pg_notify($1, '')", x.s.WakeChannel())
	return err
}

// ignoreDone drops the error of a rollback after the driver already ended
// the transaction.
func ignoreDone(err error) error {
	if errors.Is(err, sql.ErrTxDone) {
		return nil
	}
	return err
}
