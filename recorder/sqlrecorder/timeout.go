package sqlrecorder

import (
	"context"
	"errors"
	"time"
)

// errStuck is why a write that made no progress was ended.
var errStuck = errors.New("sqlrecorder: a write made no progress")

// watch is ctx, ended with errStuck once d of real time went by without a
// call of alive; d 0: never. No driver bounds a write by itself: a
// connection whose other end is gone, and on Postgres a lock somebody
// keeps, hold it for as long as they last.
func watch(ctx context.Context, d time.Duration) (_ context.Context, alive, stop func()) {
	if d <= 0 {
		return ctx, func() {}, func() {}
	}
	ctx, cancel := context.WithCancelCause(ctx)
	t := time.AfterFunc(d, func() { cancel(errStuck) })
	return ctx, func() { t.Reset(d) }, func() { t.Stop(); cancel(nil) }
}

// await runs fn, the end of a transaction, and leaves it behind when ctx
// ends first: database/sql gives a commit and a rollback no ctx, and the
// MySQL driver waits for their answer without end. Its goroutine and
// connection go once the driver gives up. A commit left behind may have
// landed; every write is an upsert, so writing again is safe.
func await(ctx context.Context, fn func() error) error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
