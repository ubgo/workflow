package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// table is the journal.Table of a Store: each Update one transaction that
// locks the run rows it reads, or the transaction its ctx already carries.
type table struct{ s *Store }

// Update implements journal.Table.
func (t *table) Update(ctx context.Context, fn func(journal.Tx) error) error {
	return t.s.inTx(ctx, func(_ context.Context, x *sqlTx) error { return fn(x) })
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
	wake  map[string]bool // limit keys whose free slots this write changed
	due   bool            // the write made a run claimable now: notify at commit
}

// rowMeta is what a transaction knows of a run row beyond the state: the
// columns the backend keeps beside it, as read, changed by the backend's
// statements before the save writes them back.
type rowMeta struct {
	created    bool
	keepKey    bool
	library    bool
	queue      string
	priority   int64
	paused     bool
	blocked    string // the limit key hash the run waits for; "" none
	leaseUntil int64
	holder     string
	holds      int64 // limit slots held
	source     string
	tick       int64
	recs       map[int64][]byte // the record rows as read, by rev
}

// kept reports whether the run's key names it after it ends.
func (m *rowMeta) kept() bool { return m.keepKey || m.library }

// inTx runs fn in a transaction, saves every run fn read or created, and
// commits; a transaction the database aborts for contention runs again. A
// ctx that already carries one of this store's transactions runs fn in it,
// and the outer call saves and commits.
func (s *Store) inTx(ctx context.Context, fn func(ctx context.Context, x *sqlTx) error) error {
	if x, ok := ctx.Value(txKey{s}).(*sqlTx); ok {
		return fn(ctx, x)
	}
	if err := s.clock.sync(ctx); err != nil {
		return err
	}
	return retry(ctx, retryable, func() error { return s.once(ctx, fn) })
}

// inTxKeyed is inTx for a write that inserts keyed runs: a unique key that
// refuses one also runs it again, and the second run finds the run that
// won the key.
func (s *Store) inTxKeyed(ctx context.Context, fn func(ctx context.Context, x *sqlTx) error) error {
	if x, ok := ctx.Value(txKey{s}).(*sqlTx); ok {
		return fn(ctx, x)
	}
	if err := s.clock.sync(ctx); err != nil {
		return err
	}
	again := func(err error) bool { return retryable(err) || uniqueViolation(err) }
	return retry(ctx, again, func() error { return s.once(ctx, fn) })
}

// onTx runs fn in the caller's own transaction (TxBackend) and saves
// every run it read or created there; the caller commits or rolls back.
func (s *Store) onTx(ctx context.Context, tx *sql.Tx, fn func(ctx context.Context, x *sqlTx) error) error {
	if tx == nil {
		return fmt.Errorf("%w: a nil *sql.Tx", ErrInvalid)
	}
	if err := s.clock.sync(ctx); err != nil {
		return err
	}
	if err := s.lockWrite(ctx, tx); err != nil {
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

func newTx(ctx context.Context, s *Store, tx *sql.Tx) *sqlTx {
	return &sqlTx{ctx: ctx, s: s, tx: tx, runs: map[journal.RunID]*journal.RunState{}, rows: map[journal.RunID]*rowMeta{}, wake: map[string]bool{}}
}

// once is one try of inTx.
//
// On SQLite a transaction, once begun, is not cut short by its caller's
// ctx: the driver stops a statement on a cancel by interrupting the
// connection, and a connection interrupted inside a write transaction has
// been seen to keep the database's write lock after it was given back, so
// every later write waited for the busy timeout and failed. The
// transaction is short (it waits at most the busy timeout for the lock);
// a ctx cancelled before it begins still stops it.
func (s *Store) once(ctx context.Context, fn func(ctx context.Context, x *sqlTx) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.pg() {
		ctx = context.WithoutCancel(ctx)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, ignoreDone(tx.Rollback()))
		}
	}()
	if err := s.lockWrite(ctx, tx); err != nil {
		return err
	}
	x := newTx(ctx, s, tx)
	if err := fn(context.WithValue(ctx, txKey{s}, x), x); err != nil {
		return err
	}
	if err := x.save(); err != nil {
		return err
	}
	if err := x.notifyDue(); err != nil {
		return err
	}
	return tx.Commit()
}

// notifyDue sends the store's wake notification when the write made a run
// claimable now. Postgres holds it until the commit and drops it on a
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
	if s.pg() {
		return nil
	}
	_, err := tx.ExecContext(ctx, "UPDATE "+s.name(tblMeta)+" SET n = n + 1 WHERE id = 1")
	return err
}

// Run implements journal.Tx: the run, its row locked until the
// transaction ends. A pruned run is gone.
func (x *sqlTx) Run(id journal.RunID) (*journal.RunState, error) {
	if st := x.runs[id]; st != nil {
		return st, nil
	}
	blob, m, err := x.lockRow(id)
	if err != nil || m == nil {
		return nil, err
	}
	recs, err := x.loadRecords(id, m)
	if err != nil {
		return nil, err
	}
	st, err := join(blob, recs)
	if err != nil {
		return nil, err
	}
	x.track(id, st, m)
	return st, nil
}

// lockRow reads and locks a run's row; nil when there is none or it was
// pruned.
func (x *sqlTx) lockRow(id journal.RunID) ([]byte, *rowMeta, error) {
	s := x.s
	var (
		blob                    []byte
		m                       rowMeta
		keep, lib, paused, pr   int64
		blocked, holder, source sql.NullString
	)
	q := s.sql("SELECT state, keep_key, library, queue, rank, paused, blocked, lease_until, holder, holds, source, tick, pruned FROM " +
		s.name(tblRuns) + " WHERE id = ?" + s.forUpdate())
	err := x.tx.QueryRowContext(x.ctx, q, string(id)).Scan(&blob, &keep, &lib, &m.queue, &m.priority, &paused, &blocked, &m.leaseUntil,
		&holder, &m.holds, &source, &m.tick, &pr)
	if errors.Is(err, sql.ErrNoRows) || err == nil && pr == 1 {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	m.priority = -m.priority
	m.keepKey, m.library, m.paused = keep == 1, lib == 1, paused == 1
	m.blocked, m.holder, m.source = blocked.String, holder.String, source.String
	return blob, &m, nil
}

// loadRecords reads every record row of a run.
func (x *sqlTx) loadRecords(id journal.RunID, m *rowMeta) (map[int64]*journal.Stored, error) {
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT rev, data FROM "+x.s.name(tblRecords)+" WHERE run = ?"), string(id))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	m.recs = map[int64][]byte{}
	out := map[int64]*journal.Stored{}
	for rows.Next() {
		var rev int64
		var data []byte
		if err := rows.Scan(&rev, &data); err != nil {
			return nil, err
		}
		s := &journal.Stored{}
		if err := json.Unmarshal(data, s); err != nil {
			return nil, fmt.Errorf("sqlstore: run %s, record rev %d: %w", id, rev, err)
		}
		m.recs[rev], out[rev] = data, s
	}
	return out, rows.Err()
}

// Create implements journal.Tx.
func (x *sqlTx) Create(st *journal.RunState) error {
	if x.runs[st.Run] != nil {
		return fmt.Errorf("sqlstore: run %s created twice", st.Run)
	}
	x.track(st.Run, st, &rowMeta{created: true, recs: map[int64][]byte{}})
	return nil
}

func (x *sqlTx) track(id journal.RunID, st *journal.RunState, m *rowMeta) {
	x.runs[id], x.rows[id] = st, m
	x.order = append(x.order, id)
}

// save writes every run the transaction read or created. A run that
// stopped (failed, changed or ended) gives back every limit slot it held,
// whichever write stopped it; the runs waiting for those slots are made
// due last, after every row of the transaction is written.
func (x *sqlTx) save() error {
	for _, id := range x.order {
		st, m := x.runs[id], x.rows[id]
		if st.Status.Stopped() && m.holds > 0 {
			if err := x.release(id, false); err != nil {
				return err
			}
		}
		if err := x.saveRun(st, m); err != nil {
			return err
		}
	}
	return x.wakeBlocked()
}

// saveRun writes one run's row and the record rows that changed.
func (x *sqlTx) saveRun(st *journal.RunState, m *rowMeta) error {
	blob, recs, err := split(st)
	if err != nil {
		return err
	}
	if err := x.writeRow(st, m, blob); err != nil {
		return err
	}
	return x.writeRecords(st.Run, m, recs)
}

// runCols are the columns writeRow writes, in its order; id is last.
const runCols = "flow, run_key, key_hash, key_ref, keep_key, library, status, pin, queue, rank, paused, blocked, wake_at, claim_at, due_at, lease_until," +
	" token, holder, holds, cancel_asked, parent, source, tick, created_at, ended_at, pruned, state, id"

// writeRow inserts or updates the run row: the blob and the columns
// statements select on, written from the state in the same statement.
func (x *sqlTx) writeRow(st *journal.RunState, m *rowMeta, blob []byte) error {
	s := x.s
	var keyHash, keyRef, parent, holder, blocked any
	if st.Key != "" {
		keyRef = hashKey(st.Flow, st.Key)
		// An operator holding a done run (to reset it) keeps its key: a new
		// run of the key beside the reset would be two runs of one key. A
		// cancelled run is final, so its key is free.
		if !st.Status.Ended() || m.kept() || st.Operator && st.Status == journal.RunDone {
			keyHash = keyRef
		}
	}
	if st.Parent != nil {
		parent = string(st.Parent.Run)
	}
	if st.Status != journal.RunRunning && !st.Operator {
		m.leaseUntil, m.holder = 0, ""
	}
	if m.holder != "" {
		holder = m.holder
	}
	if m.blocked != "" {
		blocked = m.blocked
	}
	wake := wakeAt(st, m)
	claim := wake
	if m.paused {
		claim = nil
	} else if m.blocked != "" {
		full, err := x.full(m.blocked)
		if err != nil {
			return err
		}
		if full {
			claim = nil
		}
	}
	if c, ok := claim.(int64); ok && c <= nanos(x.s.clock.now()) {
		x.due = true
	}
	cols := []any{st.Flow, st.Key, keyHash, keyRef, boolInt(m.keepKey), boolInt(m.library), string(st.Status), st.Pin, m.queue, -m.priority,
		boolInt(m.paused), blocked, wake, claim, dueAt(st), m.leaseUntil, st.Token, holder, m.holds, boolInt(st.CancelAsked), parent, m.source, m.tick,
		nanos(st.Created), nanos(st.Ended), 0, blob, string(st.Run)}
	var q string
	if m.created {
		q = "INSERT INTO " + s.name(tblRuns) + " (" + runCols + ") VALUES (" + strings.Repeat("?, ", len(cols)-1) + "?)"
	} else {
		sets := strings.Split(runCols, ", ")
		q = "UPDATE " + s.name(tblRuns) + " SET " + strings.Join(sets[:len(sets)-1], " = ?, ") + " = ? WHERE id = ?"
	}
	if _, err := x.tx.ExecContext(x.ctx, s.sql(q), cols...); err != nil {
		return fmt.Errorf("sqlstore: write run %s: %w", st.Run, err)
	}
	m.created = false
	return nil
}

// wakeAt is when the run's state makes it claimable: a queued run's due
// time (an operator's lease end while one holds it), a waiting run's
// deadline, a running run's lease end; nil when none of them makes it due.
// dueAt is the run's own due time for the due_at column, NULL when none.
func dueAt(st *journal.RunState) any {
	if st.DueAt.IsZero() {
		return nil
	}
	return nanos(st.DueAt)
}

func wakeAt(st *journal.RunState, m *rowMeta) any {
	switch {
	case st.Operator && st.Status == journal.RunQueued:
		return m.leaseUntil
	case st.Status == journal.RunQueued:
		return nanos(st.DueAt)
	case st.Status == journal.RunWaiting:
		if !st.DueAt.IsZero() {
			return nanos(st.DueAt)
		}
	case st.Status == journal.RunRunning:
		if m.leaseUntil > 0 {
			return m.leaseUntil
		}
	}
	return nil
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
