package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// The engine's one rule for calls into code it does not own: a host hook
// (an Observer, an Interceptor) or a Backend method. Such a call may fail,
// panic, hang or enter twice; whatever it does, a run's outcome does not
// change, nothing is created twice and nothing saved is lost. A failure or
// a panic while a run is held gives the run back after the give-back delay
// and is logged (a panic in a hook the host called itself, such as a
// StartInterceptor in Start, is raised to that caller); a call that hangs is
// bounded by the lease; a second entry of an interceptor's next finds the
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

// bounded is ctx cut off one lease from now: a backend call that hangs is
// given up before the lease it may hold has ended.
func (e *Engine) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, e.opt.lease)
}

// backend calls fn, a Backend method, under guard and bounded.
func (e *Engine) backend(ctx context.Context, what string, fn func(context.Context) error) error {
	bctx, cancel := e.bounded(ctx)
	defer cancel()
	return guard(what, func() error { return fn(bctx) })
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
