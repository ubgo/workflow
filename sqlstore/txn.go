package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// sqlTx is one transaction of the store and the runs it read for change.
type sqlTx struct {
	// ctx ends as the transaction does, for its statements. In a write it carries
	// the transaction (txKey), so a call of the journal's rules under it joins this
	// one. A function that has x takes no ctx of its own.
	ctx    context.Context
	s      *Store
	tx     *sql.Tx
	runs   map[journal.RunID]*journal.RunState
	rows   map[journal.RunID]*rowMeta
	order  []journal.RunID
	locks  lockSet     // which run rows it locked, and which it read without a lock
	limits limitLedger // what it did to limit keys, for its save
	due    bool        // the write made a run claimable now, or ended one: notify at commit
	// readOnly: a read (Snapshot, Input, View) in a transaction of its own
	// that locks nothing, writes nothing and is rolled back.
	readOnly bool
	// oneTry: the app's own transaction (onTx), which cannot be run again.
	oneTry bool
	// hasty: it waits for no lock longer than deadWait (waitLess).
	hasty bool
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
	// pausesHeld are the pause locks it has, shared. start is what openStart read.
	pausesHeld map[string]bool
	start      *startRead
	// skipRows are the limit rows lockSkipped locked and read, by the key's hash.
	skipRows map[string]limitRow
}

func newTx(ctx context.Context, s *Store, tx *sql.Tx) *sqlTx {
	return &sqlTx{ctx: ctx, s: s, tx: tx, runs: map[journal.RunID]*journal.RunState{}, rows: map[journal.RunID]*rowMeta{},
		locks: newLockSet(), limits: newLimitLedger()}
}

// table is the journal.Table of a Store: each Update one transaction that
// locks the run rows it reads, or the transaction its ctx already carries.
type table struct{ s *Store }

// Update implements journal.Table.
func (t *table) Update(ctx context.Context, fn func(journal.Tx) error) error {
	if _, in := ctx.Value(txKey{t.s}).(*sqlTx); !in && ctx.Value(readKey{}) != nil {
		return t.s.read(ctx, laneWork, func(x *sqlTx) error { return fn(x) })
	}
	return t.s.inTx(ctx, func(x *sqlTx) error {
		if err := fn(x); err != nil {
			return err
		}
		if run, ok := ctx.Value(inlineKey{}).(journal.RunID); ok {
			return x.leaseInline(run)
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
func (s *Store) inTx(ctx context.Context, fn func(x *sqlTx) error) error {
	return s.inTxLane(ctx, laneWork, fn)
}

// inTxLane is inTx for a transaction that waits in lane l (gate).
func (s *Store) inTxLane(ctx context.Context, l lane, fn func(x *sqlTx) error) error {
	if x, ok := ctx.Value(txKey{s}).(*sqlTx); ok {
		return fn(x)
	}
	if err := s.syncClock(ctx, l); err != nil {
		return err
	}
	return s.again(ctx, l, retryable, fn)
}

// inTxKeyed is inTx for a write that inserts keyed runs: a unique key that
// refuses one also runs it again, and the second run finds the run that
// won the key.
func (s *Store) inTxKeyed(ctx context.Context, fn func(x *sqlTx) error) error {
	return s.inTxKeyedLane(ctx, laneWork, fn)
}

// inTxKeyedLane is inTxKeyed for a transaction that waits in lane l (gate).
func (s *Store) inTxKeyedLane(ctx context.Context, l lane, fn func(x *sqlTx) error) error {
	if x, ok := ctx.Value(txKey{s}).(*sqlTx); ok {
		return fn(x)
	}
	if err := s.syncClock(ctx, l); err != nil {
		return err
	}
	return s.again(ctx, l, func(err error) bool { return retryable(err) || uniqueViolation(err) }, fn)
}

// again runs a transaction until it is through or fails for a reason of its own.
// The runs a try read without a lock and must not are locked first in the next, in
// one walk with all it did lock: any of them may be deeper than another. The pause
// locks of the try come before them.
func (s *Store) again(ctx context.Context, l lane, may func(error) bool, fn func(x *sqlTx) error) error {
	var trees, alone []journal.RunID
	var pauses []string
	hasty := false
	begun := time.Now()
	return retry(ctx, may, func() error {
		var try *sqlTx
		err := s.once(ctx, l, func(x *sqlTx) error {
			try = x
			if hasty {
				if err := x.waitLess(); err != nil {
					return err
				}
			}
			if err := x.lockPausesShared(slices.Clone(pauses)...); err != nil {
				return err
			}
			if err := x.lockFirst(trees, alone); err != nil {
				return err
			}
			return fn(x)
		})
		err = s.judgeSlow(ctx, time.Since(begun), err)
		var re *relockError
		if errors.As(err, &re) {
			hasty = try.hasty
			pauses = slices.AppendSeq(slices.Clone(re.pauses), maps.Keys(try.pausesHeld))
			trees = append(slices.Clone(try.locks.trees), re.ids...)
			alone = append(append(alone, re.moved...), try.locks.held...)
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
// its caller set. Not so with _txlock=immediate: there the BEGIN itself waits, for up to the
// busy timeout. The engine stops the pass at its fence all the same.
func (s *Store) once(ctx context.Context, l lane, fn func(x *sqlTx) error) (err error) {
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
	x.ctx = context.WithValue(ctx, txKey{s}, x)
	if err = fn(x); err == nil {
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
//
// Not so on SQLite when the app opened the file with _txlock=immediate: then each read takes
// the write lock as it begins, and a file that is busy for the whole busy timeout refuses it:
// the pass ends, and its run is given back. sql.TxOptions.ReadOnly would spare that with
// modernc.org/sqlite (mattn/go-sqlite3 ignores it), but then the app's own writes wait longer
// for the lock: in 20 pairs of runs of an app under load their longest wait was 4.8 s in the
// middle, not 0.9 s. With 200 signals sent to one run the whole took 26 to 31 % longer too.
func (s *Store) read(ctx context.Context, l lane, fn func(x *sqlTx) error) (err error) {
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
	var conn *sql.Conn
	var tx *sql.Tx
	err = dbx.Fresh(ctx, func() (err error) {
		if conn, err = s.db.Conn(ctx); err != nil {
			return err
		}
		if tx, err = conn.BeginTx(s.whole(ctx), opts); err != nil { // as once: a SQLite transaction is never cut short
			_ = conn.Close()
		}
		return err
	})
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx = s.whole(ctx)
	x := newTx(ctx, s, tx)
	x.readOnly = true
	defer func() { // also when fn panics
		if rb := ignoreDone(tx.Rollback()); err == nil {
			err = rb
		}
		err = cutShort(ctx, err)
	}()
	if err := s.endWhenSilent(ctx, tx); err != nil { // or vacuum waits for a reader that died
		return err
	}
	return fn(x)
}

// serialPlans turns parallel plans off for the rest of a Postgres transaction.
// The store reads few rows, and such a plan leaves shared memory taken for as long
// as its connection lives: with the 64 MB a container has by default, some fifty
// of them made Postgres refuse an admission (53100). A transaction of the app's
// own, and a read of one statement, keep the server's setting.
const serialPlans = "set_config('max_parallel_workers_per_gather', '0', true)"

// cutShort names the caller's ctx as the reason of a transaction that ended
// under a statement: database/sql rolls it back when the ctx ends, and the next
// statement then only hears that it is over, or that its connection is gone. A
// statement still on its way to Postgres only hears that the network was too slow.
func cutShort(ctx context.Context, err error) error {
	if ctx.Err() != nil && (errors.Is(err, sql.ErrTxDone) || errors.Is(err, driver.ErrBadConn) || errors.Is(err, os.ErrDeadlineExceeded)) {
		return fmt.Errorf("%w: %w", ctx.Err(), err)
	}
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
	_, err := x.exec("SELECT pg_notify($1, '')", x.s.WakeChannel())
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
