package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// The engine's one rule for calls into code it does not own: a host hook
// (an Observer, a StartInterceptor) or a Backend method. Such a call may fail,
// panic, hang or enter twice; whatever it does, a run's outcome does not
// change, nothing is created twice and nothing saved is lost. A failure or
// a panic while a run is held gives the run back after the give-back delay
// and is logged (a panic in a hook the host called itself, such as a
// StartInterceptor in Start, is raised to that caller); a call that hangs is
// bounded by the lease when it honours its ctx; a second entry of an interceptor's next finds the
// first's result. Every such call in a worker goroutine goes through guard
// or bounded.

// errPanicked marks a panic turned into an error.
var errPanicked = errors.New("engine: a call panicked")

// guard runs fn and turns a panic into an error wrapping errPanicked.
func guard(what string, fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %s: %v", errPanicked, what, r)
		}
	}()
	return fn()
}

// bounded is ctx cut off one lease from now: a backend call that hangs and
// honours its ctx is given up within one lease. A call that ignores its ctx
// is not cut off (the call runs in the caller's goroutine); the lease's own
// fence still stops the pass it belongs to, and every write it may make late
// is fenced by its lease token (6.5).
func (e *Engine) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, e.opt.lease)
}

// backend calls fn, a Backend method, under guard and bounded.
func (e *Engine) backend(ctx context.Context, what string, fn func(context.Context) error) error {
	bctx, cancel := e.bounded(ctx)
	defer cancel()
	return guard(what, func() error { return fn(bctx) })
}

// write is backend for a call that may change statuses: it tells the
// observers of each change once the call has returned.
func (e *Engine) write(ctx context.Context, what string, fn func(context.Context) ([]journal.Change, error)) (cs []journal.Change, err error) {
	err = e.backend(ctx, what, func(ctx context.Context) (err error) { cs, err = fn(ctx); return err })
	if err != nil {
		return nil, err // a commit nobody can be sure of tells nothing
	}
	e.noticeChanges(cs, "")
	return cs, nil
}

// recovered ends a worker goroutine that panicked: it logs the panic, runs
// then (a give-back, a fence) and lets the worker live on.
func (e *Engine) recovered(what string, then func()) {
	r := recover()
	if r == nil {
		return
	}
	e.logf(slog.LevelError, "a call panicked; the worker lives on", "where", what, "panic", r)
	if then != nil {
		_ = guard(what+": after a panic", func() error { then(); return nil })
	}
}

// pause waits d or until ctx ends, so a failing call is not retried in a
// tight loop.
func (e *Engine) pause(ctx context.Context, d time.Duration) {
	t := e.opt.clock.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C():
	case <-ctx.Done():
	}
}

// bounding is the Journal a pass is given: each call is bounded by one lease
// and a panic is its error, so a store that hangs or panics under the
// contract's pass ends that pass instead of holding its slot for good.
type bounding struct{ e *Engine }

func (b bounding) Snapshot(ctx context.Context, run journal.RunID) (s journal.Snapshot, err error) {
	err = b.e.backend(ctx, "Snapshot", func(ctx context.Context) (err error) { s, err = b.e.be.Snapshot(ctx, run); return err })
	return s, err
}

func (b bounding) Put(ctx context.Context, run journal.RunID, lease journal.Lease, recs ...journal.Record) error {
	return b.e.backend(ctx, "Put", func(ctx context.Context) error { return b.e.be.Put(ctx, run, lease, recs...) })
}

func (b bounding) Reset(ctx context.Context, run journal.RunID, lease journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	return b.e.write(ctx, "Reset", func(ctx context.Context) ([]journal.Change, error) { return b.e.be.Reset(ctx, run, lease, req) })
}

func (b bounding) Deliver(ctx context.Context, run journal.RunID, sig journal.Record) ([]journal.Change, error) {
	return b.e.write(ctx, "Deliver", func(ctx context.Context) ([]journal.Change, error) { return b.e.be.Deliver(ctx, run, sig) })
}

func (b bounding) Input(ctx context.Context, run journal.RunID, key string) (in []byte, err error) {
	err = b.e.backend(ctx, "Input", func(ctx context.Context) (err error) { in, err = b.e.be.Input(ctx, run, key); return err })
	return in, err
}

// boundedScheduler is the Scheduler the engine calls: each call is bounded
// by one lease and a panic is its error.
type boundedScheduler struct {
	e  *Engine
	sc Scheduler
}

func (b boundedScheduler) PutSchedule(ctx context.Context, row ScheduleRow, byOperator bool) error {
	return b.e.backend(ctx, "PutSchedule", func(ctx context.Context) error { return b.sc.PutSchedule(ctx, row, byOperator) })
}

func (b boundedScheduler) DeleteSchedule(ctx context.Context, flow, name string) error {
	return b.e.backend(ctx, "DeleteSchedule", func(ctx context.Context) error { return b.sc.DeleteSchedule(ctx, flow, name) })
}

func (b boundedScheduler) ListSchedules(ctx context.Context) (rows []ScheduleRow, err error) {
	err = b.e.backend(ctx, "ListSchedules", func(ctx context.Context) (err error) { rows, err = b.sc.ListSchedules(ctx); return err })
	return rows, err
}

func (b boundedScheduler) FireDue(ctx context.Context, n int) (rows []ScheduleRow, err error) {
	err = b.e.backend(ctx, "FireDue", func(ctx context.Context) (err error) { rows, err = b.sc.FireDue(ctx, n); return err })
	return rows, err
}

func (b boundedScheduler) Advance(ctx context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (ok bool, err error) {
	err = b.e.backend(ctx, "Advance", func(ctx context.Context) (err error) {
		ok, err = b.sc.Advance(ctx, flow, name, prev, next, tick, run)
		return err
	})
	return ok, err
}

func (b boundedScheduler) PauseSchedule(ctx context.Context, flow, name string, paused bool) error {
	return b.e.backend(ctx, "PauseSchedule", func(ctx context.Context) error { return b.sc.PauseSchedule(ctx, flow, name, paused) })
}
