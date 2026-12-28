package sqlstore

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// maxTxAttempts is how many times a transaction the database aborted for
// contention (a Postgres deadlock or serialization failure, SQLite busy)
// is run again before the error is returned.
const maxTxAttempts = 8

// retryable reports whether err is the database aborting a transaction
// for contention, so running it again is safe and likely to succeed.
// Drivers are told apart by the methods their errors have, so this
// package imports none of them.
func retryable(err error) bool {
	var st interface{ SQLState() string }
	if errors.As(err, &st) {
		switch st.SQLState() {
		case "40001", "40P01": // serialization_failure, deadlock_detected
			return true
		}
	}
	var code interface{ Code() int }
	if errors.As(err, &code) {
		switch code.Code() & 0xff {
		case 5, 6: // SQLITE_BUSY, SQLITE_LOCKED
			return true
		}
	}
	return false
}

// retry runs fn until it succeeds, fails for another reason, or has been
// aborted maxTxAttempts times, with a short random pause between runs.
func retry(ctx context.Context, fn func() error) error {
	var err error
	for i := 0; i < maxTxAttempts; i++ {
		if err = fn(); err == nil || !retryable(err) {
			return err
		}
		d := time.Duration(1+rand.IntN(5<<i)) * time.Millisecond
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(d):
		}
	}
	return err
}
