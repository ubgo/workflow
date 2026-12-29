package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"
	"math/rand/v2"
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
// misuse or an ended ctx is not tried again.
func (s *Store) tx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	var err error
	for try := range s.retries + 1 {
		if try > 0 && !pause(ctx, rand.N(pauseBound(try))) {
			return err
		}
		if err = s.once(ctx, fn); err == nil || errors.Is(err, workflow.ErrMisuse) || ctx.Err() != nil {
			return err
		}
	}
	return err
}

func (s *Store) once(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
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
