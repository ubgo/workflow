// Package sqlitetest keeps runs in a SQLite file, for tests: one row per run,
// each change one transaction. The real SQL store is package sqlstore.
package sqlitetest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ubgo/workflow/journal"
	_ "modernc.org/sqlite" // the driver, registered as "sqlite"
)

// table is a journal.Table on one SQLite table.
type table struct{ db *sql.DB }

// Open opens, and creates, the store in a file.
func Open(path string) (*journal.Store, *sql.DB, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		return nil, nil, err
	}
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS runs (id TEXT PRIMARY KEY, state BLOB NOT NULL)`); err != nil {
		return nil, nil, errors.Join(err, db.Close())
	}
	return journal.NewStore(table{db}, journal.StoreOptions{}), db, nil
}

// Update implements journal.Table: a transaction that takes SQLite's write
// lock when it begins, so two processes never read the same run for change.
// A ctx already done is refused; once begun, the transaction runs to its end
// on a ctx no cancel reaches. database/sql rolls a transaction back when its
// ctx ends, and the Exec or Commit after it answers ErrTxDone, not the
// caller's cancel, and may leave the write lock held.
func (t table) Update(ctx context.Context, fn func(journal.Tx) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	sqlTx, err := t.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, sqlTx.Rollback())
		}
	}()
	x := &tx{ctx: ctx, sql: sqlTx, runs: map[journal.RunID]*journal.RunState{}}
	if err := fn(x); err != nil {
		return err
	}
	for id, st := range x.runs {
		b, err := json.Marshal(st)
		if err != nil {
			return err
		}
		if _, err := sqlTx.ExecContext(ctx, `
			INSERT INTO runs (id, state) VALUES (?, ?)
			ON CONFLICT (id) DO UPDATE SET state = excluded.state`, string(id), b); err != nil {
			return err
		}
	}
	return sqlTx.Commit()
}

type tx struct {
	ctx  context.Context
	sql  *sql.Tx
	runs map[journal.RunID]*journal.RunState
}

// Run implements journal.Tx.
func (x *tx) Run(id journal.RunID) (*journal.RunState, error) {
	if st := x.runs[id]; st != nil {
		return st, nil
	}
	var b []byte
	err := x.sql.QueryRowContext(x.ctx, `SELECT state FROM runs WHERE id = ?`, string(id)).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	st := &journal.RunState{}
	if err := json.Unmarshal(b, st); err != nil {
		return nil, fmt.Errorf("run %s: %w", id, err)
	}
	x.runs[id] = st
	return st, nil
}

// Create implements journal.Tx.
func (x *tx) Create(st *journal.RunState) error {
	x.runs[st.Run] = st
	return nil
}
