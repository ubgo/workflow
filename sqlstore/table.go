package sqlstore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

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
}

// rowMeta is what a transaction knows of a run row beyond the state.
type rowMeta struct {
	created    bool
	leaseUntil int64
	holder     string
	queue      string
	priority   int64
	paused     int64
	keep       bool             // the key names the run for good, also after it ends
	recs       map[int64][]byte // the record rows as read, by rev
}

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
	return retry(ctx, func() error { return s.once(ctx, fn) })
}

// once is one try of inTx.
func (s *Store) once(ctx context.Context, fn func(ctx context.Context, x *sqlTx) error) (err error) {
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
	x := &sqlTx{ctx: ctx, s: s, tx: tx, runs: map[journal.RunID]*journal.RunState{}, rows: map[journal.RunID]*rowMeta{}}
	if err := fn(context.WithValue(ctx, txKey{s}, x), x); err != nil {
		return err
	}
	if err := x.save(); err != nil {
		return err
	}
	return tx.Commit()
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
// transaction ends.
func (x *sqlTx) Run(id journal.RunID) (*journal.RunState, error) {
	if st := x.runs[id]; st != nil {
		return st, nil
	}
	s := x.s
	var (
		blob   []byte
		m      rowMeta
		holder sql.NullString
		keep   int64
	)
	q := s.sql("SELECT state, lease_until, holder, queue, priority, paused, keep_key FROM " +
		s.name(tblRuns) + " WHERE id = ?" + s.forUpdate())
	err := x.tx.QueryRowContext(x.ctx, q, string(id)).Scan(&blob, &m.leaseUntil, &holder, &m.queue, &m.priority, &m.paused, &keep)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	m.holder, m.keep = holder.String, keep == 1
	recs, err := x.loadRecords(id, &m)
	if err != nil {
		return nil, err
	}
	st, err := join(blob, recs)
	if err != nil {
		return nil, err
	}
	x.track(id, st, &m)
	return st, nil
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

// save writes every run the transaction read or created.
func (x *sqlTx) save() error {
	for _, id := range x.order {
		if err := x.saveRun(x.runs[id], x.rows[id]); err != nil {
			return err
		}
	}
	return nil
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

// writeRow inserts or updates the run row: the blob and the columns
// statements select on, written from the state in the same statement.
func (x *sqlTx) writeRow(st *journal.RunState, m *rowMeta, blob []byte) error {
	s := x.s
	var keyHash, parent, holder any
	if st.Key != "" && (!st.Status.Ended() || m.keep) {
		keyHash = hashKey(st.Flow, st.Key)
	}
	if st.Parent != nil {
		parent = string(st.Parent.Run)
	}
	if st.Status != journal.RunRunning {
		m.leaseUntil, m.holder = 0, ""
	}
	if m.holder != "" {
		holder = m.holder
	}
	cols := []any{st.Flow, st.Key, keyHash, boolInt(m.keep), string(st.Status), st.Pin, m.queue, m.priority, m.paused, claimAt(st, m), m.leaseUntil,
		st.Token, holder, boolInt(st.CancelAsked), parent, nanos(st.Created), nanos(st.Ended), blob}
	if m.created {
		q := s.sql("INSERT INTO " + s.name(tblRuns) + " (flow, run_key, key_hash, keep_key, status, pin, queue, priority, paused, claim_at, lease_until," +
			" token, holder, cancel_asked, parent, created_at, ended_at, state, id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
		if _, err := x.tx.ExecContext(x.ctx, q, append(cols, string(st.Run))...); err != nil {
			return fmt.Errorf("sqlstore: create run %s: %w", st.Run, err)
		}
		m.created = false
		return nil
	}
	q := s.sql("UPDATE " + s.name(tblRuns) + " SET flow = ?, run_key = ?, key_hash = ?, keep_key = ?, status = ?, pin = ?, queue = ?, priority = ?, paused = ?, claim_at = ?," +
		" lease_until = ?, token = ?, holder = ?, cancel_asked = ?, parent = ?, created_at = ?, ended_at = ?, state = ? WHERE id = ?")
	_, err := x.tx.ExecContext(x.ctx, q, append(cols, string(st.Run))...)
	return err
}

// claimAt is when a claim may take the run: a queued run's due time, a
// waiting run's deadline, a running run's lease end; nil when none of them
// makes it due.
func claimAt(st *journal.RunState, m *rowMeta) any {
	switch st.Status {
	case journal.RunQueued:
		return nanos(st.DueAt)
	case journal.RunWaiting:
		if !st.DueAt.IsZero() {
			return nanos(st.DueAt)
		}
	case journal.RunRunning:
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
