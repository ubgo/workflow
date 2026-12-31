package dbconn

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
	// LockWait is the longest the database waits for one lock for this store.
	// It gives up long before the store does, so a call whose ctx ended, or
	// whose client is gone, leaves nothing behind that waits, and whoever
	// queues behind a waiting ALTER TABLE goes on soon. The store then starts
	// the transaction again, until its own time is over.
	LockWait = time.Second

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

// Work is what a transaction does, on its connection and nothing else.
type Work func(ctx context.Context, c *Conn) error

// Purpose is what a transaction is for.
type Purpose int

const (
	Reading  Purpose = iota // nothing is changed
	Writing                 // rows
	Changing                // the tables: Migrate, one at a time
)

// Write runs fn in a transaction, started again after a failure, until the
// store's write timeout. op names it in an error.
func (p *Pool) Write(ctx context.Context, op string, fn Work) error {
	return p.Bounded(ctx, op, Writing, fn)
}

func (p *Pool) Bounded(ctx context.Context, op string, what Purpose, fn Work) error {
	ctx, cancel := p.Limit(ctx)
	defer cancel()
	return p.Again(ctx, op, p.set.Retries, pauseMax, func() error { return p.Transact(ctx, what, fn) })
}

// Read is write for a transaction that changes nothing. None begins once
// until ended, and one at work ends with ctx alone, since a search of a large
// history may take long.
func (p *Pool) Read(ctx, until context.Context, op string, fn Work) error {
	return p.Again(until, op, p.set.Retries, pauseMax, func() error {
		return p.Transact(until, Reading, func(_ context.Context, c *Conn) error { return fn(ctx, c) })
	})
}

func (p *Pool) Limit(ctx context.Context) (context.Context, context.CancelFunc) {
	if p.set.Timeout == 0 {
		return ctx, func() {}
	}
	return context.WithTimeoutCause(ctx, p.set.Timeout, errSlow)
}

// Outlive is a ctx that ends the write timeout after ctx did.
func (p *Pool) Outlive(ctx context.Context) (context.Context, context.CancelFunc) {
	out, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	stop := func() bool { return true }
	if p.set.Timeout > 0 {
		stop = context.AfterFunc(ctx, func() {
			if pause(out, p.set.Timeout) {
				cancel(fmt.Errorf("%w: %w", errSlow, ctx.Err()))
			}
		})
	}
	return out, func() { stop(); cancel(nil) }
}

// Answers reports whether the database still does.
func (p *Pool) Answers(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, giveBack)
	defer cancel()
	return p.Read(ctx, ctx, "look for the database", func(context.Context, *Conn) error { return nil }) == nil
}

// Again calls fn until it works or ctx ends, with a random pause up to rest
// in between. Losing a lock to another writer may happen any number of
// times; any other failure, retries times.
func (p *Pool) Again(ctx context.Context, op string, retries int, rest time.Duration, fn func() error) error {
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

// Transact is the one place this package takes a connection. It bounds what
// the session may wait for (begin), runs fn between BEGIN and COMMIT, or
// ROLLBACK when it only reads, puts the session back as the app had it, and
// closes the connection for good when any of that is in doubt, so none goes
// back to the pool with a transaction, a lock or a setting of ours.
func (p *Pool) Transact(ctx context.Context, what Purpose, fn Work) error {
	sc, err := p.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer sc.Close()
	c := &Conn{c: sc, set: &p.set}
	restore, err := p.begin(ctx, c, what)
	if err == nil {
		err = fn(ctx, c)
	}
	if err == nil && what != Reading {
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
