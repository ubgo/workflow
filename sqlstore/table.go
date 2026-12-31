package sqlstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/sqliteconn"
)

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

// forUpdate is the row lock of a read for change; a read-only transaction
// locks nothing.
func (x *sqlTx) forUpdate() string {
	if x.readOnly {
		return ""
	}
	return x.s.forUpdate()
}

// readKey marks a ctx whose journal call only reads (Backend.Snapshot,
// Input, View): its Update runs in a read-only transaction.
type readKey struct{}

// reading is ctx for a journal call that only reads.
func reading(ctx context.Context) context.Context { return context.WithValue(ctx, readKey{}, true) }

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

// rowMeta is what a transaction knows of a run row beyond the state: the
// columns the backend keeps beside it, as read, changed by the backend's
// statements before the save writes them back.
type rowMeta struct {
	created  bool
	peeked   bool // read without a lock (sqlTx.peeks)
	keepKey  bool
	library  bool
	queue    string
	priority int64
	paused   bool
	blocked  string // the limit key hash the run waits for; "" none
	// wasBlocked is blocked as last read or written: a write that is not a
	// claim of a run that waited for a key lets the next waiters be woken
	// (wakeBlocked), since this one may have been among those made
	// claimable and leaves them now. taken marks the claim's own write.
	wasBlocked string
	taken      bool
	woken      string // the key the run was woken for, until the wake is passed on; "" none
	recheck    int64  // when a blocked run is claimable anyway (Admission.RecheckAt); 0 none
	outside    int64  // the HeldOutside count of blocked at the refusal
	claimAt    int64  // the claim_at column as read; 0 none
	leaseUntil int64
	deadAt     int64 // the dead_at column (deadAt); 0 none
	holder     string
	holds      int64 // limit slots held
	named      bool  // the run named a limit key once (the named column)
	stale      bool  // and its version or its generation is another since (namedStale)
	pin        int   // the state's, as last read or written, for stale
	generation int
	source     string
	letGo      bool   // the let_go column (journal.RunState.LetGo)
	madeBy     string // the run whose call or body made this one; "" none
	tick       int64
	ended      bool             // the run had stopped (ended, failed, changed) when its row was read
	recs       map[int64][]byte // the record rows as read, by rev
	read       *rowRead         // the row as read, while nothing was written since
	written    []any            // the columns this transaction last wrote, in runRow's order
}

// rowRead is what a run's row held when it was read, so a run a transaction
// only looked at is not written back.
type rowRead struct {
	blob []byte
	meta rowMeta
}

// untouched reports whether the run would be written as it was read.
func (m *rowMeta) untouched(blob []byte) bool {
	if m.created || m.read == nil || !bytes.Equal(blob, m.read.blob) {
		return false
	}
	now := *m
	now.read, now.recs, now.written = nil, nil, nil
	now.pin, now.generation = m.read.meta.pin, m.read.meta.generation // in the blob
	return reflect.DeepEqual(now, m.read.meta)
}

// The values of the named column beside 0 (tables.go).
const (
	namedOnce = 1
	// namedStale: a move, an upgrade or a new generation came since, so the keys
	// in the run's limit rows may not be its keys any more. Its next admission
	// names them again.
	namedStale = 2
)

// namedCol is the run's named column, as st is written.
func (m *rowMeta) namedCol(st *journal.RunState) int64 {
	m.stale = m.named && (m.stale || !m.created && (m.pin != st.Pin || m.generation != st.Generation))
	m.pin, m.generation = st.Pin, st.Generation
	switch {
	case m.stale:
		return namedStale
	case m.named:
		return namedOnce
	}
	return 0
}

// kept reports whether the run's key names it after it ends.
func (m *rowMeta) kept() bool { return m.keepKey || m.library }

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

// peekDown lets the transaction read runs down the tree without a lock, and with
// upTo the ones above the run's parent.
func (x *sqlTx) peekDown() {
	if x.s.pg() && !x.readOnly {
		x.peeks = true
	}
}

// upTo says that the write changes nothing above the parent p names.
func (x *sqlTx) upTo(p *journal.Parent) {
	if p != nil {
		x.top[p.Run] = true
	}
}

// onTx runs fn in the caller's own transaction (TxBackend) and saves
// every run it read or created there; the caller commits or rolls back.
func (s *Store) onTx(ctx context.Context, tx *sql.Tx, fn func(ctx context.Context, x *sqlTx) error) error {
	if tx == nil {
		return fmt.Errorf("%w: a nil *sql.Tx", ErrInvalid)
	}
	ctx = s.whole(ctx)
	if err := s.needsReadCommitted(ctx, tx); err != nil {
		return err
	}
	if err := s.lockWrite(ctx, tx); err != nil {
		return err
	}
	// On the app's connection: it may hold the pool's only one.
	if err := s.syncClockOn(ctx, tx); err != nil {
		return err
	}
	x := newTx(ctx, s, tx)
	if err := fn(context.WithValue(ctx, txKey{s}, x), x); err != nil {
		return err
	}
	if err := x.save(); err != nil {
		return err
	}
	return x.notifyDue()
}

// needsReadCommitted refuses an app's transaction on Postgres that reads from a
// snapshot (repeatable read, serializable). It would lock a limit's row or the
// pauses, and then read them as they were before the lock: a run would start
// past a full limit, or in a paused flow.
func (s *Store) needsReadCommitted(ctx context.Context, tx *sql.Tx) error {
	if !s.pg() {
		return nil
	}
	var level string
	if err := tx.QueryRowContext(ctx, "SELECT current_setting('transaction_isolation')").Scan(&level); err != nil {
		return err
	}
	if level != "read committed" && level != "read uncommitted" { // the same on Postgres
		return fmt.Errorf("%w: the transaction is %s, and a run can only start or settle in one that is read committed: begin it with sql.LevelReadCommitted", ErrInvalid, level)
	}
	return nil
}

func newTx(ctx context.Context, s *Store, tx *sql.Tx) *sqlTx {
	return &sqlTx{ctx: ctx, s: s, tx: tx, runs: map[journal.RunID]*journal.RunState{}, rows: map[journal.RunID]*rowMeta{}, wake: map[string]bool{}, given: map[string]int64{},
		below: map[journal.RunID]bool{}, top: map[journal.RunID]bool{}, locked: map[journal.RunID]bool{}}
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

// begin begins a write transaction. On SQLite the caller's ctx bounds the wait
// for a connection, which the app may share, and nothing after it. release gives its connection back once it
// has ended; on SQLite, when it failed, only after nothing of it is left open:
// a refused COMMIT keeps the transaction (sqliteconn).
func (s *Store) begin(ctx context.Context) (tx *sql.Tx, release func(failed bool), err error) {
	if s.pg() {
		// Whatever the server's default is: a statement that waited for a lock
		// must see what the one before it wrote (needsReadCommitted).
		tx, err = s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		return tx, func(bool) {}, err
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	ctx = context.WithoutCancel(ctx)
	release = func(failed bool) {
		if failed {
			sqliteconn.End(ctx, conn)
		}
		_ = conn.Close()
	}
	if tx, err = conn.BeginTx(ctx, nil); err != nil {
		release(true)
		return nil, nil, err
	}
	return tx, release, nil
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

// lockWrite takes SQLite's write lock before the transaction reads
// anything (the meta row), so two transactions never both read and then
// deadlock upgrading to a write. Postgres locks rows as they are read.
func (s *Store) lockWrite(ctx context.Context, tx *sql.Tx) error {
	return s.lockWriteBy(ctx, tx, time.Time{})
}

// lockWriteBy is lockWrite that waits for the SQLite write lock at most
// until deadline (none when zero): the busy timeout of the transaction's
// connection is cut to the time left while it waits, then put back. A wait
// that reaches the deadline fails with context.DeadlineExceeded.
func (s *Store) lockWriteBy(ctx context.Context, tx *sql.Tx, deadline time.Time) (err error) {
	if s.pg() {
		return nil
	}
	if !deadline.IsZero() {
		left := time.Until(deadline)
		if left <= 0 {
			return context.DeadlineExceeded
		}
		var was int64
		if err := tx.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&was); err != nil {
			return err
		}
		if ms := left.Milliseconds() + 1; ms < was {
			if _, err := tx.ExecContext(ctx, "PRAGMA busy_timeout = "+strconv.FormatInt(ms, 10)); err != nil {
				return err
			}
			defer func() {
				if _, rerr := tx.ExecContext(ctx, "PRAGMA busy_timeout = "+strconv.FormatInt(was, 10)); rerr != nil {
					err = errors.Join(err, rerr)
				}
				if err != nil && !time.Now().Before(deadline) {
					err = errors.Join(context.DeadlineExceeded, err)
				}
			}()
		}
	}
	res, err := tx.ExecContext(ctx, "UPDATE "+s.name(tblMeta)+" SET n = n + 1 WHERE id = 1")
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n == 1 {
		return err
	}
	// No meta row: the tables came from Contribution in the app's own
	// migration, not from Migrate. The update above already holds the write
	// lock; the row is made here, once.
	_, err = tx.ExecContext(ctx, "INSERT INTO "+s.name(tblMeta)+" (id, n) VALUES (1, 1) ON CONFLICT (id) DO NOTHING")
	return err
}

// Run implements journal.Tx: the run, its row locked until the
// transaction ends. A pruned run is gone.
func (x *sqlTx) Run(id journal.RunID) (*journal.RunState, error) {
	if st := x.runs[id]; st != nil {
		return st, nil
	}
	if x.skip[id] || x.start != nil && x.start.run == id && x.start.free {
		return nil, nil
	}
	var st *journal.RunState
	var m *rowMeta
	if x.peeks && x.below[id] && !x.locked[id] {
		blob, meta, recs, err := x.peek(id)
		if err != nil || meta == nil {
			return nil, err
		}
		if st, err = join(blob, recs); err != nil {
			return nil, &unreadableError{run: id, err: err}
		}
		m = meta
	} else {
		blob, meta, err := x.lockRow(id)
		if err != nil || meta == nil {
			return nil, err
		}
		x.held, m = append(x.held, id), meta
		c := x.ahead[id].decoded()
		if c == nil {
			if c, err = decode(blob); err != nil {
				return nil, &unreadableError{run: id, err: err}
			}
		}
		recs, err := x.loadRecords(id, m, c.saved())
		if err != nil {
			return nil, err
		}
		if st, err = c.join(recs); err != nil {
			return nil, &unreadableError{run: id, err: err}
		}
		delete(x.ahead, id) // read, and maybe large
	}
	st.LetGo = m.letGo
	m.pin, m.generation = st.Pin, st.Generation
	x.track(id, st, m)
	return st, nil
}

// peek reads a run and its records without a lock, in one statement, so they
// belong together; nil as lockRow. The rest of its row is not read: a write that
// changes the run does not go on.
func (x *sqlTx) peek(id journal.RunID) ([]byte, *rowMeta, map[int64]*journal.Stored, error) {
	s := x.s
	rows, err := x.tx.QueryContext(x.ctx, s.sql("SELECT -1, state, let_go FROM "+s.name(tblRuns)+" WHERE id = ? AND pruned = 0 UNION ALL SELECT rev, data, NULL FROM "+s.name(tblRecords)+" WHERE run = ?"), string(id), string(id))
	if err != nil {
		return nil, nil, nil, err
	}
	defer rows.Close()
	var blob []byte
	m := &rowMeta{peeked: true, recs: map[int64][]byte{}}
	recs := map[int64]*journal.Stored{}
	for rows.Next() {
		var rev int64
		var data []byte
		var letGo sql.NullInt64
		if err := rows.Scan(&rev, &data, &letGo); err != nil {
			return nil, nil, nil, err
		}
		if rev < 0 {
			blob, m.letGo = data, letGo.Int64 == 1
			continue
		}
		if recs[rev], err = record(id, rev, data); err != nil {
			return nil, nil, nil, err
		}
		m.recs[rev] = data
	}
	if err := rows.Err(); err != nil || blob == nil {
		return nil, nil, nil, err
	}
	m.read = &rowRead{blob: blob, meta: *m}
	return blob, m, recs, nil
}

func record(id journal.RunID, rev int64, data []byte) (*journal.Stored, error) {
	s := &journal.Stored{}
	if err := json.Unmarshal(data, s); err != nil {
		return nil, &unreadableError{run: id, err: fmt.Errorf("record rev %d: %w", rev, err)}
	}
	return s, nil
}

// lockRow reads and locks a run's row; nil when there is none or it was
// pruned.
func (x *sqlTx) lockRow(id journal.RunID) ([]byte, *rowMeta, error) {
	if a := x.ahead[id]; a != nil {
		return a.blob, a.meta, nil
	}
	blob, m, err := scanLocked(x.tx.QueryRowContext(x.ctx, x.s.sql("SELECT "+lockCols+" FROM "+x.s.name(tblRuns)+" WHERE id = ?"+x.forUpdate()), string(id)).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, nil
	}
	return blob, m, err
}

// lockCols are the columns scanLocked reads, in its order.
const lockCols = "state, keep_key, library, queue, rank, paused, blocked, woken, made_by, recheck_at, outside, lease_until, holder, holds, named, source, tick, pruned, status, dead_at, let_go, claim_at"

// scanLocked reads a run's row, the columns named before lockCols into first;
// nil when the run was pruned.
func scanLocked(scan func(...any) error, first ...any) ([]byte, *rowMeta, error) {
	var (
		blob                         []byte
		m                            rowMeta
		keep, lib, paused, named, pr int64
		blocked, woken, madeBy       sql.NullString
		holder, source               sql.NullString
		recheck, dead, letGo, claim  sql.NullInt64
		status                       string
	)
	err := scan(append(first, &blob, &keep, &lib, &m.queue, &m.priority, &paused, &blocked, &woken, &madeBy, &recheck, &m.outside, &m.leaseUntil,
		&holder, &m.holds, &named, &source, &m.tick, &pr, &status, &dead, &letGo, &claim)...)
	if err != nil || pr == 1 {
		return nil, nil, err
	}
	m.priority = -m.priority
	m.ended = journal.RunStatus(status).Stopped()
	m.keepKey, m.library, m.paused, m.named = keep == 1, lib == 1, paused == 1, named != 0
	m.stale = named == namedStale
	m.blocked, m.holder, m.source, m.recheck = blocked.String, holder.String, source.String, recheck.Int64
	m.deadAt, m.letGo = dead.Int64, letGo.Int64 == 1
	m.wasBlocked, m.woken, m.madeBy, m.claimAt = m.blocked, woken.String, madeBy.String, claim.Int64
	m.read = &rowRead{blob: blob, meta: m}
	return blob, &m, nil
}

// loadRecords reads every record row of a run, none of one that saved none.
func (x *sqlTx) loadRecords(id journal.RunID, m *rowMeta, saved bool) (map[int64]*journal.Stored, error) {
	m.recs = map[int64][]byte{}
	out := map[int64]*journal.Stored{}
	if !saved {
		return out, nil
	}
	add := func(rev int64, data []byte) (err error) {
		m.recs[rev] = data
		out[rev], err = record(id, rev, data)
		return err
	}
	if a := x.ahead[id]; a != nil {
		for rev, data := range a.recs {
			if err := add(rev, data); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT rev, data FROM "+x.s.name(tblRecords)+" WHERE run = ?"), string(id))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rev int64
		var data []byte
		if err := rows.Scan(&rev, &data); err != nil {
			return nil, err
		}
		if err := add(rev, data); err != nil {
			return nil, err
		}
	}
	return out, rows.Err()
}

// Create implements journal.Tx.
func (x *sqlTx) Create(st *journal.RunState) error {
	if x.readOnly {
		return fmt.Errorf("%w: a read creates no run", ErrInvalid)
	}
	if x.runs[st.Run] != nil {
		return fmt.Errorf("sqlstore: run %s created twice", st.Run)
	}
	x.track(st.Run, st, &rowMeta{created: true, recs: map[int64][]byte{}})
	return nil
}

func (x *sqlTx) track(id journal.RunID, st *journal.RunState, m *rowMeta) {
	x.runs[id], x.rows[id] = st, m
	x.order = append(x.order, id)
	if !x.peeks {
		return
	}
	if st.Parent != nil && (x.top[id] || x.below[id]) {
		x.below[st.Parent.Run] = true
	}
	for _, l := range st.Children {
		x.below[l.Run] = true
	}
	for _, p := range st.Past {
		for _, l := range p.Children {
			x.below[l.Run] = true
		}
	}
}

// save writes every run the transaction read or created. A run that
// stopped (failed, changed or ended) gives back every limit slot it held,
// whichever write stopped it; the runs waiting for those slots are made
// due last, after every row of the transaction is written.
func (x *sqlTx) save() error {
	if err := x.saveFrom(0); err != nil || len(x.relock) > 0 {
		return err // asOne says which runs come first
	}
	return x.wakeBlocked()
}

// saveFrom writes the runs the transaction read or created from the i-th
// on: a Create of many runs writes each new run as it goes (a later run of
// the call finds its key) without writing the earlier ones again.
func (x *sqlTx) saveFrom(i int) error {
	if x.readOnly {
		return fmt.Errorf("%w: a read writes nothing", ErrInvalid)
	}
	for _, id := range x.order[i:] {
		st, m := x.runs[id], x.rows[id]
		if m.peeked {
			same, err := m.unchanged(st)
			if err != nil {
				return err
			}
			if !same {
				x.relock = append(x.relock, id)
			}
			continue
		}
		if st.Status.Stopped() && m.holds > 0 {
			if err := x.release(id, false); err != nil {
				return err
			}
		}
		if err := x.saveRun(st, m); err != nil {
			return err
		}
	}
	return x.flushRows()
}

// asOne is a write's answer err, unless the runs it read without a lock must be
// locked first: one it changed, or one another write changed since. Each was a
// read of its own, so together they are one moment only when all of them are
// still as they were read, in one statement at the end. That holds for a refusal
// too: it may rest on a mix no moment had.
func (x *sqlTx) asOne(err error) error {
	if len(x.relock) > 0 {
		return &relockError{ids: x.relock}
	}
	var ids []string
	for _, id := range x.order {
		if x.rows[id].peeked {
			ids = append(ids, string(id))
		}
	}
	for part := range slices.Chunk(ids, lockChunk) {
		if again := x.sameAsRead(part); again != nil {
			var re *relockError
			if err != nil && !errors.As(again, &re) {
				return err // the transaction is over: err says why
			}
			return again
		}
	}
	return err
}

// sameAsRead answers relockError with the peeked runs that are not as they were
// read. The database hashes them, so they do not travel a second time.
func (x *sqlTx) sameAsRead(ids []string) error {
	s := x.s
	in := " IN (" + marks(len(ids)) + ")"
	rows, err := x.tx.QueryContext(x.ctx, s.sql("SELECT id, -1, sha256(state) FROM "+s.name(tblRuns)+" WHERE id"+in+" AND pruned = 0 UNION ALL SELECT run, rev, sha256(data) FROM "+s.name(tblRecords)+" WHERE run"+in),
		append(anys(ids), anys(ids)...)...)
	if err != nil {
		return err
	}
	defer rows.Close()
	same := map[journal.RunID]int{}
	for rows.Next() {
		var id journal.RunID
		var rev int64
		var now []byte
		if err := rows.Scan(&id, &rev, &now); err != nil {
			return err
		}
		m := x.rows[id]
		was, ok := m.read.blob, true
		if rev >= 0 {
			was, ok = m.recs[rev]
		}
		if sum := sha256.Sum256(was); ok && bytes.Equal(sum[:], now) {
			same[id]++
		} else {
			same[id] = math.MinInt
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	var moved []journal.RunID
	for _, id := range ids {
		if id := journal.RunID(id); same[id] != 1+len(x.rows[id].recs) {
			moved = append(moved, id)
		}
	}
	if len(moved) > 0 {
		return &relockError{moved: moved}
	}
	return nil
}

// unchanged reports whether a run read without a lock is as it was read.
func (m *rowMeta) unchanged(st *journal.RunState) (bool, error) {
	blob, recs, err := split(st)
	if err != nil || st.LetGo != m.letGo || !bytes.Equal(blob, m.read.blob) || len(recs) != len(m.recs) {
		return false, err
	}
	for rev, r := range recs {
		data, err := json.Marshal(r)
		if err != nil || !bytes.Equal(data, m.recs[rev]) {
			return false, err
		}
	}
	return true, nil
}

// saveRun writes one run's row and the record rows that changed.
func (x *sqlTx) saveRun(st *journal.RunState, m *rowMeta) error {
	blob, recs, err := split(st)
	if err != nil {
		return err
	}
	if m.letGo = st.LetGo; m.untouched(blob) {
		if m.blocked != "" {
			x.wake[m.blocked] = true // a freed slot may have passed over this row while it was held
		}
		return x.writeRecords(st.Run, m, recs) // a record may change in place, under its rev
	}
	m.read = nil
	created := m.created
	if !m.created && m.ended && !st.Status.Stopped() {
		// A resume or reset makes the run live again: a pause skips stopped
		// runs (SetPaused), so its paused column is read afresh.
		if m.paused, err = x.pausedFor(st.Flow, m.queue); err != nil {
			return err
		}
	}
	if err := x.writeRow(st, m, blob); err != nil {
		return err
	}
	if created {
		if err := x.writeLabels(st); err != nil {
			return err
		}
	}
	if ended := st.Status.Stopped(); !m.created && ended != m.ended {
		// the run stopped, or a resume or reset made it live again: its limit rows follow
		if m.named {
			if _, err := x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+x.s.name(tblRunLimits)+" SET live = ? WHERE run = ?"), boolInt(!ended), string(st.Run)); err != nil {
				return err
			}
		}
		m.ended = ended
		x.due = x.due || ended // who waits for its result looks at once (6.2.1)
	}
	return x.writeRecords(st.Run, m, recs)
}

// writeRow inserts or updates the run row: the blob and the columns
// statements select on, written from the state in the same statement.
func (x *sqlTx) writeRow(st *journal.RunState, m *rowMeta, blob []byte) error {
	x.settleMeta(st, m)
	at := claimTimes(st, m)
	if c, ok := at.claim.(int64); ok && x.s.clock.dueBy(c) {
		x.due = true
	}
	row := runRow(st, m, at, blob)
	if !m.created && sameCols(m.written, row.vals) {
		return nil // written by this transaction already, unchanged since
	}
	var q string
	if m.created {
		q = row.insert(x.s.name(tblRuns))
	} else {
		q = row.update(x.s.name(tblRuns))
	}
	if x.together && !m.created {
		if err := x.keepRow(row, len(blob)); err != nil {
			return err
		}
	} else if _, err := x.tx.ExecContext(x.ctx, x.s.sql(q), row.vals...); err != nil {
		return fmt.Errorf("sqlstore: write run %s: %w", st.Run, err)
	}
	if m.wasBlocked != "" && !m.taken {
		x.wake[m.wasBlocked] = true
	}
	m.created, m.written, m.wasBlocked, m.taken = false, row.vals, m.blocked, false
	return nil
}

// settleMeta clears what the run no longer has in this state: a lease, a wait
// for a slot, a wake.
func (x *sqlTx) settleMeta(st *journal.RunState, m *rowMeta) {
	if st.Status != journal.RunRunning && !st.Operator {
		m.leaseUntil, m.holder = 0, ""
	}
	if st.Status.Stopped() { // a stopped run waits for no slot: it leaves the key's waiters
		m.blocked = ""
	}
	if m.blocked == "" {
		m.recheck, m.outside = 0, 0
	}
	if st.Status != journal.RunRunning { // the claim ended with no admission
		x.passWake(m)
	}
}

// rowTimes are the wake_at, claim_at and dead_at columns; nil is NULL.
type rowTimes struct{ wake, claim, dead any }

// claimTimes says when a claim may take the run, or end it.
func claimTimes(st *journal.RunState, m *rowMeta) rowTimes {
	at := rowTimes{wake: wakeAt(st, m), dead: deadAt(st, m)}
	if m.deadAt, _ = at.dead.(int64); m.deadAt == heldDown {
		at.wake = nil // nor is it among the waiters of a key: a freed slot is for one that can take it
	}
	switch {
	case m.paused || at.dead != nil: // endDead ends the second, no claim hands it out
	case m.blocked != "" && (!st.Operator || m.leaseUntil == 0): // one an operator holds is due when that lease ends, whatever its key says
		at.claim = rechecked(at.wake, m.recheck) // until the save offers it a slot (wakeBlocked)
	default:
		at.claim = at.wake
	}
	return at
}

// keyCols are the key_hash and key_ref columns of the run.
func keyCols(st *journal.RunState, m *rowMeta) (hash, ref any) {
	if st.Key == "" {
		return nil, nil
	}
	ref = hashKey(st.Flow, st.Key)
	// An operator holding a done run (to reset it) keeps its key: a new
	// run of the key beside the reset would be two runs of one key. A
	// cancelled run is final, so its key is free.
	if !st.Status.Ended() || m.kept() || st.Operator && st.Status == journal.RunDone {
		hash = ref
	}
	return hash, ref
}

// runRowCols is how many columns runRow has.
const runRowCols = 40

// rowVals are the columns of a run's row and their values, in the same order.
// The names are an array, which costs no allocation in a write of a run.
type rowVals struct {
	names [runRowCols]string
	vals  []any
	size  int // bytes of its state (keepRow)
}

func (r *rowVals) add(name string, val any) {
	r.names[len(r.vals)] = name
	r.vals = append(r.vals, val)
}

// insert is the statement that inserts the row.
func (r *rowVals) insert(table string) string {
	return "INSERT INTO " + table + " (" + strings.Join(r.names[:], ", ") + ") VALUES (" + marks(len(r.names)) + ")"
}

// update is the statement that writes the row whose key is the last column.
func (r *rowVals) update(table string) string {
	const key = runRowCols - 1
	return "UPDATE " + table + " SET " + strings.Join(r.names[:key], " = ?, ") + " = ? WHERE " + r.names[key] + " = ?"
}

// runRow is the row of a run as it is written. id is last (update).
func runRow(st *journal.RunState, m *rowMeta, at rowTimes, blob []byte) rowVals {
	r := rowVals{vals: make([]any, 0, runRowCols)}
	keyHash, keyRef := keyCols(st, m)
	needs := needsOf(st)
	var parent, oldGen, letGo any
	if st.Parent != nil {
		parent = string(st.Parent.Run)
	}
	if old := st.OldestGeneration(); !old.IsZero() && !st.Status.Stopped() {
		oldGen = nanos(old)
	}
	if st.LetGo {
		letGo = 1
	}
	r.add("flow", st.Flow)
	r.add("run_key", st.Key)
	r.add("key_hash", keyHash)
	r.add("key_ref", keyRef)
	r.add("keep_key", boolInt(m.keepKey))
	r.add("library", boolInt(m.library))
	r.add("status", string(st.Status))
	r.add("pin", st.Pin)
	r.add("queue", m.queue)
	r.add("needs", needs)
	r.add("rank", -m.priority)
	r.add("paused", boolInt(m.paused))
	r.add("blocked", orNull(m.blocked))
	r.add("woken", orNull(m.woken))
	r.add("part", partOf(m.queue, needs, st.Flow, st.Pin))
	r.add("calls", len(st.Calls))
	r.add("made_by", orNull(m.madeBy))
	r.add("recheck_at", orNull(m.recheck))
	r.add("outside", m.outside)
	r.add("wake_at", at.wake)
	r.add("claim_at", at.claim)
	r.add("due_at", dueAt(st))
	r.add("lease_until", m.leaseUntil)
	r.add("token", st.Token)
	r.add("holder", orNull(m.holder))
	r.add("holds", m.holds)
	r.add("named", m.namedCol(st))
	r.add("cancel_asked", boolInt(st.CancelAsked))
	r.add("dead_at", at.dead)
	r.add("parent", parent)
	r.add("source", m.source)
	r.add("tick", m.tick)
	r.add("created_at", nanos(st.Created))
	r.add("ended_at", nanos(st.Ended))
	r.add("pruned", 0)
	r.add("prune_wait", nil)
	r.add("old_gen", oldGen)
	r.add("let_go", letGo)
	r.add("state", blob)
	r.add("id", string(st.Run))
	return r
}

// orNull is v, or NULL for its zero value.
func orNull[T comparable](v T) any {
	var zero T
	if v == zero {
		return nil
	}
	return v
}

// partOf names the group of runs one worker can claim alike.
func partOf(queue, needs, flow string, pin int) string {
	return hashKey(queue, needs, flow, strconv.Itoa(pin))
}

// passWake answers the wake a claimed run took from its key's waiters: the
// next ones are woken when the transaction saves, if a slot is still free.
func (x *sqlTx) passWake(m *rowMeta) {
	if m.woken != "" {
		x.freed(m.woken)
		m.woken = ""
	}
}

// sameCols reports whether a row's columns equal the ones last written.
func sameCols(a, b []any) bool {
	if a == nil || len(a) != len(b) {
		return false
	}
	for i := range a {
		x, xb := a[i].([]byte)
		y, yb := b[i].([]byte)
		switch {
		case xb || yb:
			if xb != yb || !bytes.Equal(x, y) {
				return false
			}
		case a[i] != b[i]:
			return false
		}
	}
	return true
}

// dueAt is the run's own due time for the due_at column, NULL when none.
func dueAt(st *journal.RunState) any {
	if st.DueAt.IsZero() {
		return nil
	}
	return nanos(st.DueAt)
}

// deadAt is when a claim may end the run: a running run asked to cancel, once
// its worker is dead for certain, and not before the time a claim that works on
// it set (endDead). A run held down for the end of one above it keeps heldDown.
// It is nil for any other run.
func deadAt(st *journal.RunState, m *rowMeta) any {
	switch {
	case st.Status.Ended():
		return nil
	case m.deadAt == heldDown:
		return int64(heldDown)
	case st.Status != journal.RunRunning || !st.CancelAsked || m.leaseUntil == 0:
		return nil
	}
	return max(m.leaseUntil, m.deadAt)
}

// wakeAt is when the run's state makes it claimable: a queued run's due
// time (an operator's lease end while one holds it), a waiting run's
// deadline, a running run's lease end; nil when none of them makes it due.
func wakeAt(st *journal.RunState, m *rowMeta) any {
	switch {
	case st.Operator && st.Status == journal.RunQueued:
		// A queued run an operator holds is claimable at the later of
		// the lease's end and its own due time: before its due time a
		// claim's Begin refuses it, so an earlier claim time would only
		// make a candidate no claim can take.
		if d := nanos(st.DueAt); !st.DueAt.IsZero() && d > m.leaseUntil {
			return d
		}
		return m.leaseUntil
	case st.Status == journal.RunQueued:
		return nanos(st.DueAt)
	case st.Status == journal.RunWaiting:
		if st.DueAt.IsZero() {
			return nil
		}
		// An operator's lease holds the run like a worker's (6.2,
		// AcquireForOperator): a deadline that passes under it waits for
		// the lease to end.
		if d := nanos(st.DueAt); !st.Operator || m.leaseUntil <= d {
			return d
		}
		return m.leaseUntil
	case st.Status == journal.RunRunning:
		if m.leaseUntil > 0 {
			return m.leaseUntil
		}
	}
	return nil
}

// rechecked is the claim time of a run waiting for a full key: its wake
// time, but not before recheck, or never (nil) when it has no recheck time.
func rechecked(wake any, recheck int64) any {
	w, ok := wake.(int64)
	if !ok || recheck == 0 {
		return nil
	}
	return max(w, recheck)
}

// needsOf is the run's needs column: what a worker must hold to open it
// (backend.ClaimRequest.Holds), sorted, one per line; "" when nothing.
func needsOf(st *journal.RunState) string {
	var out []string
	if scheme, ok := strings.CutPrefix(st.KeyHash, "hmac-sha256/"); ok {
		out = append(out, "hash:"+scheme)
	}
	out = append(out, st.NeedsKey...)
	if len(out) == 0 {
		return ""
	}
	slices.Sort(out)
	return strings.Join(slices.Compact(out), "\n")
}

// writeRecords inserts the record versions the write made, rewrites one
// whose bytes changed, and deletes the versions no place holds any more.
func (x *sqlTx) writeRecords(run journal.RunID, m *rowMeta, recs map[int64]*journal.Stored) error {
	s := x.s
	seen := make(map[int64]bool, len(recs))
	for rev, r := range recs {
		seen[rev] = true
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		old, had := m.recs[rev]
		switch {
		case !had:
			_, err = x.tx.ExecContext(x.ctx, s.sql("INSERT INTO "+s.name(tblRecords)+" (run, rev, data) VALUES (?, ?, ?)"), string(run), rev, b)
		case !bytes.Equal(old, b):
			_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblRecords)+" SET data = ? WHERE run = ? AND rev = ?"), b, string(run), rev)
		}
		if err != nil {
			return err
		}
		m.recs[rev] = b
	}
	for rev := range m.recs {
		if seen[rev] {
			continue
		}
		if _, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(tblRecords)+" WHERE run = ? AND rev = ?"), string(run), rev); err != nil {
			return err
		}
		delete(m.recs, rev)
	}
	return nil
}

// writeLabels writes a new run's labels to the label index.
func (x *sqlTx) writeLabels(st *journal.RunState) error {
	if len(st.Labels) == 0 {
		return nil
	}
	names := make([]string, 0, len(st.Labels))
	for k := range st.Labels {
		names = append(names, k)
	}
	slices.Sort(names)
	q := x.s.sql("INSERT INTO " + x.s.name(tblLabels) + " (run, name, value) VALUES (?, ?, ?)")
	for _, k := range names {
		if _, err := x.tx.ExecContext(x.ctx, q, string(st.Run), k, st.Labels[k]); err != nil {
			return fmt.Errorf("sqlstore: write label %q of run %s: %w", k, st.Run, err)
		}
	}
	return nil
}
