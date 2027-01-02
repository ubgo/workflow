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
	var re *relockError
	if errors.As(err, &re) {
		return true
	}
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

// uniqueViolation reports whether err is a unique key refusing a row: two
// transactions created a run for one key at once. Run again, the loser
// finds the winner's run.
func uniqueViolation(err error) bool {
	if errors.Is(err, errKeyCame) {
		return true
	}
	var st interface{ SQLState() string }
	if errors.As(err, &st) && st.SQLState() == "23505" {
		return true
	}
	var code interface{ Code() int }
	if errors.As(err, &code) {
		switch code.Code() {
		case 2067, 1555: // SQLITE_CONSTRAINT_UNIQUE, SQLITE_CONSTRAINT_PRIMARYKEY
			return true
		}
	}
	return false
}

// errKeyCame ends a try of a start that locked its limits and found then that another
// start had made a run under its key (lockSkipped). The next one finds that run first.
var errKeyCame = errors.New("sqlstore: another start took the key meanwhile")

// retry runs fn until it succeeds, fails for another reason, or has been
// aborted maxTxAttempts times, with a short random pause between runs. A write
// that has runs to lock first (relockError) runs again at once and is not
// counted: each time names runs it had not locked, so it comes to an end.
func retry(ctx context.Context, again func(error) bool, fn func() error) error {
	var err error
	for i := 0; i < maxTxAttempts; i++ {
		if err = fn(); err == nil || !again(err) {
			return err
		}
		var re *relockError
		if errors.As(err, &re) && ctx.Err() == nil {
			i--
			continue
		}
		if i == maxTxAttempts-1 { // no other run comes, so there is nothing to wait for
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
