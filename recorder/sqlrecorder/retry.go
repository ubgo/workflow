package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/ubgo/workflow"
)

// The pause before a write is tried again: a random time up to a bound that
// starts at pauseBase, doubles each try and stops at pauseMax.
const (
	pauseBase = time.Millisecond
	pauseMax  = 50 * time.Millisecond
)

// tx runs fn in a transaction, again after a failure up to the store's
// retries, with a pause between tries: a writer that lost a lock and tried
// again at once would spend its retries while the winner still holds it. A
// misuse or an ended ctx is not tried again. The write ends when it makes no
// progress for the store's write timeout: fn uses the ctx it is handed, and
// calls alive after each part of a long write.
func (s *Store) tx(ctx context.Context, fn func(ctx context.Context, tx *sql.Tx, alive func()) error) error {
	ctx, alive, stop := watch(ctx, s.timeout)
	defer stop()
	var err error
	for try := range s.retries + 1 {
		if try > 0 && !pause(ctx, rand.N(pauseBound(try))) {
			break
		}
		if err = s.once(ctx, alive, fn); err == nil || errors.Is(err, workflow.ErrMisuse) || ctx.Err() != nil {
			break
		}
	}
	if stuck := context.Cause(ctx); err != nil && errors.Is(stuck, errStuck) {
		return fmt.Errorf("%w for %s: %w (%v)", stuck, s.timeout, context.DeadlineExceeded, err)
	}
	return err
}

func (s *Store) once(ctx context.Context, alive func(), fn func(ctx context.Context, tx *sql.Tx, alive func()) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: s.d.write})
	if err != nil {
		return err
	}
	if err = s.openTables(ctx, tx); err == nil {
		err = fn(ctx, tx, alive)
	}
	if err != nil {
		_ = await(ctx, tx.Rollback)
		return err
	}
	return await(ctx, tx.Commit)
}

// openTables is the first statement of every write on MySQL: it takes the
// metadata lock of each table a write may use, before the write holds any
// row. MySQL looks for deadlocks among row locks and among metadata locks,
// never across the two: a write that held a row and then came to its next
// table could wait there behind an ALTER TABLE, the ALTER for another write,
// and that one for the row, until a timeout. FOR UPDATE makes it the lock a
// change needs (one for reading would have to be raised later, which an ALTER
// under way refuses as a deadlock); no row matches, so none is locked.
// Postgres finds a deadlock over any locks; on SQLite one transaction writes
// at a time.
func (s *Store) openTables(ctx context.Context, tx *sql.Tx) error {
	if s.d.name != MySQL.name {
		return nil
	}
	tables := []string{s.table("runs"), s.table("calls"), s.table("labels")}
	if s.archiveTable {
		tables = append(tables, s.table("archive"))
	}
	_, err := tx.ExecContext(ctx, "SELECT 1 FROM "+strings.Join(tables, ", ")+" WHERE 1 = 0 FOR UPDATE")
	return err
}

// pauseBound is the longest pause before the given retry, counted from 1.
func pauseBound(try int) time.Duration {
	d := pauseBase
	for i := 1; i < try && d < pauseMax; i++ {
		d *= 2
	}
	return min(d, pauseMax)
}

// pause waits d of real time (it lets another connection finish, so no
// injected clock drives it) and reports false when ctx ended first.
func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
