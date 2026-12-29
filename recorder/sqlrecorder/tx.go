package sqlrecorder

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/ubgo/workflow"
)

const (
	// lockWait is the longest the database waits for one lock for this store.
	// It gives up long before the store does, so a call whose ctx ended, or
	// whose client is gone, leaves nothing behind that waits, and whoever
	// queues behind a waiting ALTER TABLE goes on soon. The store then starts
	// the transaction again, until its own time is over.
	lockWait = time.Second

	// silence is how long the database keeps a transaction whose client says
	// nothing: one behind a dead network, which never closes the connection.
	silence = 10 * time.Second

	// giveBack bounds a rollback and what follows a transaction, which go on
	// after the caller's ctx ended.
	giveBack = 2 * time.Second

	// pauseMax bounds the random pause before a write starts again.
	pauseMax = 50 * time.Millisecond
)

// errSlow is why a write was ended.
var errSlow = errors.New("the write timeout is over")

// errStale is that a connection had died in the pool, before its transaction
// began.
var errStale = errors.New("the connection had died in the pool")

// work is what a transaction does, on its connection and nothing else.
type work func(ctx context.Context, c *conn) error

// purpose is what a transaction is for.
type purpose int

const (
	reading  purpose = iota // nothing is changed
	writing                 // rows
	changing                // the tables: Migrate, one at a time
)

// write runs fn in a transaction, started again after a failure, until the
// store's write timeout. op names it in an error.
func (s *Store) write(ctx context.Context, op string, fn work) error {
	return s.bounded(ctx, op, writing, fn)
}

func (s *Store) bounded(ctx context.Context, op string, what purpose, fn work) error {
	ctx, cancel := s.limit(ctx)
	defer cancel()
	return s.again(ctx, op, s.retries, pauseMax, func() error { return s.transact(ctx, what, fn) })
}

// read is write for a transaction that changes nothing. None begins once
// until ended, and one at work ends with ctx alone, since a search of a large
// history may take long.
func (s *Store) read(ctx, until context.Context, op string, fn work) error {
	return s.again(until, op, s.retries, pauseMax, func() error {
		return s.transact(until, reading, func(_ context.Context, c *conn) error { return fn(ctx, c) })
	})
}

func (s *Store) limit(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.timeout == 0 {
		return ctx, func() {}
	}
	return context.WithTimeoutCause(ctx, s.timeout, errSlow)
}

// outlive is a ctx that ends the write timeout after ctx did.
func (s *Store) outlive(ctx context.Context) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	stop := func() bool { return true }
	if s.timeout > 0 {
		stop = context.AfterFunc(ctx, func() {
			if pause(out, s.timeout) {
				cancel(fmt.Errorf("%w: %w", errSlow, ctx.Err()))
			}
		})
	}
	return out, func() { stop(); cancel(nil) }
}

// answers reports whether the database still does.
func (s *Store) answers(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, giveBack)
	defer cancel()
	return s.read(ctx, ctx, "look for the database", func(context.Context, *conn) error { return nil }) == nil
}

// again calls fn until it works or ctx ends, with a random pause up to rest
// in between. Losing a lock to another writer may happen any number of
// times; any other failure, retries times.
func (s *Store) again(ctx context.Context, op string, retries int, rest time.Duration, fn func() error) error {
	for {
		err := fn()
		if err == nil {
			return nil
		}
		if ctx.Err() == nil && !lost(err) {
			if retries == 0 || errors.Is(err, workflow.ErrMisuse) || errors.Is(err, workflow.ErrNotFound) {
				return fmt.Errorf("sqlrecorder: %s: %w", op, err)
			}
			retries--
		}
		if !pause(ctx, rand.N(rest)) {
			why := ctx.Err()
			if cause := context.Cause(ctx); cause != why {
				why = fmt.Errorf("%w (%w)", cause, why)
			}
			return fmt.Errorf("sqlrecorder: %s: %w: %w", op, why, err)
		}
	}
}

// transact is the one place this package takes a connection. It bounds what
// the session may wait for (begin), runs fn between BEGIN and COMMIT, or
// ROLLBACK when it only reads, puts the session back as the app had it, and
// closes the connection for good when any of that is in doubt, so none goes
// back to the pool with a transaction, a lock or a setting of ours.
func (s *Store) transact(ctx context.Context, what purpose, fn work) error {
	sc, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer sc.Close()
	c := &conn{c: sc, d: s.d}
	restore, err := s.begin(ctx, c, what)
	if err == nil {
		err = fn(ctx, c)
	}
	if err == nil && what != reading {
		err = c.commit(ctx)
	}
	end, cancel := context.WithTimeout(context.WithoutCancel(ctx), giveBack)
	defer cancel()
	if !c.done && (c.rollback(end) != nil || c.doubt) || restore(end) != nil {
		_ = sc.Raw(func(any) error { return driver.ErrBadConn })
	}
	if !c.began && errors.Is(err, driver.ErrBadConn) {
		err = fmt.Errorf("%w: %w", errStale, err)
	}
	return err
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
		return ctx.Err() == nil
	}
}
