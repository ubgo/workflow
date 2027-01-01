package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// Get implements backend.Backend: ErrNotFound when no run has the id or the key.
func (b *Backend) Get(ctx context.Context, ref workflow.RunRef) (r backend.RunRow, err error) {
	s := b.s
	err = s.single(ctx, laneWork, func(ctx context.Context, q dbx.Conn) error {
		r, err = b.get(ctx, q, ref)
		return err
	})
	return r, err
}

// GetTx implements backend.TxBackend: Get on the app's connection alone.
func (b *Backend) GetTx(ctx context.Context, tx *sql.Tx, ref workflow.RunRef) (backend.RunRow, error) {
	if tx == nil {
		return backend.RunRow{}, fmt.Errorf("%w: a nil *sql.Tx", ErrInvalid)
	}
	return b.get(b.s.whole(ctx), tx, ref)
}

// get reads a run row with statements of q alone, a pool or a transaction.
func (b *Backend) get(ctx context.Context, q rowReader, ref workflow.RunRef) (backend.RunRow, error) {
	s := b.s
	one := func(cond string, args ...any) (backend.RunRow, error) {
		return scanRow(q.QueryRowContext(ctx, s.sql("SELECT "+s.rowCols()+" FROM {runs} r WHERE "+cond), args...))
	}
	var (
		r   backend.RunRow
		err error
	)
	if ref.ID != "" {
		r, err = one("id = ?", string(ref.ID))
	} else { // the run that holds the key now, else the latest run it named
		h := hashKey(ref.Flow, ref.Key)
		r, err = one("key_hash = ?", h)
		if err == nil && r.Status == journal.RunDone && !r.KeepKey && !r.LibraryKey && r.Instance != "" {
			// A done run has its key only while an operator's lease holds it.
			var now time.Time
			if now, err = s.timeOn(ctx, q); err != nil {
				return backend.RunRow{}, err
			}
			r, err = one("key_hash = ? AND NOT "+endedHoldSQL, h, nanos(now))
		}
		if errors.Is(err, sql.ErrNoRows) {
			r, err = one("key_ref = ? ORDER BY created_at DESC, id DESC LIMIT 1", h)
		}
	}
	if errors.Is(err, sql.ErrNoRows) || err == nil && ref.Flow != "" && r.Flow != ref.Flow {
		return backend.RunRow{}, notFound(ref)
	}
	return r, err
}
