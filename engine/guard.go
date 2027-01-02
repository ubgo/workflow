package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// The engine's one rule for calls into code it does not own: a host hook
// (an Observer, a StartInterceptor), the codec or a Backend method. Such a call may fail,
// panic, hang or enter twice; whatever it does, a run's outcome does not
// change, nothing is created twice and nothing saved is lost. A failure or
// a panic while a run is held gives the run back after the give-back delay
// and is logged (a panic in a hook the host called itself, such as a
// StartInterceptor in Start, is raised to that caller); a call that hangs is
// bounded by one lease when it honours its ctx (what has no ctx cannot be, and its
// docs say so); a second entry of an
// interceptor's next finds the first's result; one that ends its goroutine
// (runtime.Goexit) is treated as one that panics. Every such call in a worker
// goroutine goes through guard or apart, but for those that answer at once from
// memory (a Name, the clock), and a loop over runs or schedules guards
// each of them on its own, so one that panics never stops those behind it.

// errPanicked marks a panic turned into an error.
var errPanicked = errors.New("engine: a call panicked")

// errExited is what apart raises for a call that ended its goroutine.
var errExited = errors.New("it ended its goroutine (runtime.Goexit)")

// raised is a panic of code that the engine does not own, with the place it came from:
// it is raised again on another goroutine, whose stack does not show that.
type raised struct {
	v     any
	stack []byte
}

// String is the panic's value as text.
func (r *raised) String() string { return fmt.Sprint(r.v) }

// Stack is where the code panicked.
func (r *raised) Stack() []byte { return r.stack }

// apart calls fn on a goroutine of its own and waits for it: one that ends its
// goroutine, as FailNow of a test does, would end a loop of the worker without a
// word. That is a panic with errExited here. A panic of fn is raised here as a *raised,
// which only code of the library may see (apartIn).
func apart(fn func()) {
	if r := caught(fn); r != nil {
		panic(r)
	}
}

// caught is apart that answers the panic, nil when there was none.
func caught(fn func()) *raised {
	out := &raised{v: errExited}
	over := make(chan struct{})
	go func() {
		defer close(over)
		defer func() {
			r := recover()
			if inner, isOurs := r.(*raised); isOurs { // the place where it came from first
				out = inner
			} else if r != nil {
				out = &raised{r, debug.Stack()}
			}
		}()
		fn()
		out = nil
	}()
	<-over
	return out
}

// inWorker marks the ctx of a worker: what is called with it, the code of a flow too,
// runs on a goroutine of the library.
type inWorker struct{}

// apartIn is apart for a call that may also come from the app, on its own goroutine.
// That one is the app's to end: there fn is called as it is. Code of the app, such as an
// interceptor around another one, may recover the panic, so it gets the value itself.
func apartIn(ctx context.Context, fn func()) {
	if ctx.Value(inWorker{}) == nil {
		fn()
		return
	}
	if r := caught(fn); r != nil {
		panic(r.v)
	}
}

// panicError is a panic turned into an error: it matches errPanicked.
type panicError struct {
	what string
	r    *raised
}

func (p *panicError) Error() string { return fmt.Sprintf("%v: %s: %v", errPanicked, p.what, p.r) }
func (p *panicError) Unwrap() error { return errPanicked }

// Stack is where the code panicked.
func (p *panicError) Stack() []byte { return p.r.stack }

// guard runs fn apart and turns a panic into a *panicError.
func guard(what string, fn func() error) (err error) {
	if r := caught(func() { err = fn() }); r != nil {
		return &panicError{what, r}
	}
	return err
}

// stackOf is where the panic came from that v is, or that the error v wraps, and nil when
// there is none.
func stackOf(v any) []byte {
	type stacked interface{ Stack() []byte }
	if s, ok := v.(stacked); ok {
		return s.Stack()
	}
	var s stacked
	if err, ok := v.(error); ok && errors.As(err, &s) {
		return s.Stack()
	}
	return nil
}

// bounded is ctx cut off one lease from now: a backend call that hangs and
// honours its ctx is given up within one lease. A call that ignores its ctx
// is not cut off (the caller waits for it); the lease's own
// fence still stops the pass it belongs to, and every write it may make late
// is fenced by its lease token.
func (e *Engine) bounded(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, e.opt.lease)
}

// backend calls fn, a Backend method, under guard and bounded.
func (e *Engine) backend(ctx context.Context, what string, fn func(context.Context) error) error {
	bctx, cancel := e.bounded(ctx)
	defer cancel()
	return guard(what, func() error { return fn(bctx) })
}

// call is backend for a method that answers a value.
func call[T any](ctx context.Context, e *Engine, what string, fn func(context.Context) (T, error)) (out T, err error) {
	err = e.backend(ctx, what, func(ctx context.Context) (err error) { out, err = fn(ctx); return err })
	return out, err
}

// wrote wakes this process and gives the observers what a saved write changed.
func (e *Engine) wrote(cs []journal.Change) {
	e.wake.notify()
	e.noticeChanges(cs, "")
}

// write is call for a call that may change statuses: it gives the observers each
// change once the call has returned.
func (e *Engine) write(ctx context.Context, what string, fn func(context.Context) ([]journal.Change, error)) ([]journal.Change, error) {
	cs, err := call(ctx, e, what, fn)
	if err != nil {
		return nil, err // nobody knows whether it was saved, so no notice
	}
	e.noticeChanges(cs, "")
	return cs, nil
}

// lives runs fn, a part of a worker. When it panics, that is logged, then runs (a
// give-back, a fence), and the worker continues.
func (e *Engine) lives(what string, fn, then func()) {
	err := guard(what, func() error { fn(); return nil })
	if err == nil {
		return
	}
	e.logf(slog.LevelError, "a call panicked; the worker lives on", "where", what, "err", err)
	if then != nil {
		_ = guard(what+": after a panic", func() error { then(); return nil })
	}
}

// bounding is the Journal a pass is given (within leasedJournal): each call is
// bounded by one lease and a panic is its error, so a store that hangs or panics
// under the contract's pass ends that pass instead of holding its slot for good.
type bounding struct{ e *Engine }

func (b bounding) Snapshot(ctx context.Context, run journal.RunID) (journal.Snapshot, error) {
	return call(ctx, b.e, "Snapshot", func(ctx context.Context) (journal.Snapshot, error) { return b.e.be.Snapshot(ctx, run) })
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

func (b bounding) Input(ctx context.Context, run journal.RunID, key string) ([]byte, error) {
	return call(ctx, b.e, "Input", func(ctx context.Context) ([]byte, error) { return b.e.be.Input(ctx, run, key) })
}

// boundedScheduler is the Scheduler the engine calls: each call is bounded
// by one lease and a panic is its error.
type boundedScheduler struct {
	e  *Engine
	sc backend.Scheduler
}

func (b boundedScheduler) PutSchedule(ctx context.Context, row backend.ScheduleRow, byOperator bool) error {
	return b.e.backend(ctx, "PutSchedule", func(ctx context.Context) error { return b.sc.PutSchedule(ctx, row, byOperator) })
}

func (b boundedScheduler) DeleteSchedule(ctx context.Context, flow, name string) error {
	return b.e.backend(ctx, "DeleteSchedule", func(ctx context.Context) error { return b.sc.DeleteSchedule(ctx, flow, name) })
}

func (b boundedScheduler) ListSchedules(ctx context.Context) ([]backend.ScheduleRow, error) {
	return call(ctx, b.e, "ListSchedules", b.sc.ListSchedules)
}

func (b boundedScheduler) FireDue(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
	return call(ctx, b.e, "FireDue", func(ctx context.Context) ([]backend.ScheduleRow, error) { return b.sc.FireDue(ctx, n) })
}

func (b boundedScheduler) Advance(ctx context.Context, seen backend.ScheduleRow, next, tick time.Time, run workflow.RunID) (bool, error) {
	return call(ctx, b.e, "Advance", func(ctx context.Context) (bool, error) {
		return b.sc.Advance(ctx, seen, next, tick, run)
	})
}

func (b boundedScheduler) AsSeen(ctx context.Context, seen backend.ScheduleRow) (bool, error) {
	return call(ctx, b.e, "AsSeen", func(ctx context.Context) (bool, error) { return b.sc.AsSeen(ctx, seen) })
}

func (b boundedScheduler) SetSchedulePaused(ctx context.Context, flow, name string, paused bool) error {
	return b.e.backend(ctx, "SetSchedulePaused", func(ctx context.Context) error { return b.sc.SetSchedulePaused(ctx, flow, name, paused) })
}

// boundCodec is the codec the engine calls: each call has the time of one lease, also
// where the caller has none, as a pass that seals what already happened. A call whose
// time ran out is a deadline, whatever the codec says of it, so the run is given back
// and tried later. The JSON of every host waits for nobody and stays as it is.
func boundCodec(c journal.Codec, lease time.Duration) journal.Codec {
	if c == hostkit.JSON {
		return c
	}
	b := boundedCodec{c, lease}
	hasher, hashes := c.(journal.KeyHasher)
	holder, holds := c.(journal.KeyHolder)
	switch h := (boundedHasher{hasher, lease}); {
	case hashes && holds:
		return struct {
			boundedCodec
			boundedHasher
			journal.KeyHolder
		}{b, h, holder}
	case hashes:
		return struct {
			boundedCodec
			boundedHasher
		}{b, h}
	case holds:
		return struct {
			boundedCodec
			journal.KeyHolder
		}{b, holder}
	}
	return b
}

type boundedCodec struct {
	c     journal.Codec
	lease time.Duration
}

func (b boundedCodec) Name() string { return b.c.Name() }

func (b boundedCodec) Marshal(ctx context.Context, info journal.CodecInfo, v any) (out []byte, err error) {
	err = within(ctx, b.lease, func(ctx context.Context) (err error) { out, err = b.c.Marshal(ctx, info, v); return err })
	return out, err
}

func (b boundedCodec) Unmarshal(ctx context.Context, info journal.CodecInfo, p []byte, v any) error {
	return within(ctx, b.lease, func(ctx context.Context) error { return b.c.Unmarshal(ctx, info, p, v) })
}

type boundedHasher struct {
	h     journal.KeyHasher
	lease time.Duration
}

func (b boundedHasher) KeyHashID() string { return b.h.KeyHashID() }

func (b boundedHasher) KeyHash(ctx context.Context, keyID string, p []byte) (out []byte, err error) {
	err = within(ctx, b.lease, func(ctx context.Context) (err error) { out, err = b.h.KeyHash(ctx, keyID, p); return err })
	return out, err
}

// within calls fn, code of the app, with the time d. An error after that time matches
// errOutOfTime, unless ctx itself had ended.
func within(ctx context.Context, d time.Duration, fn func(context.Context) error) error {
	bctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	var err error
	apartIn(ctx, func() { err = fn(bctx) })
	return outOfTime(ctx, bctx, err)
}

// errOutOfTime is code of the app that used up its time. It is a deadline, so a pass
// that hears it is given back.
var errOutOfTime = fmt.Errorf("engine: code of the app used up its time, which is one lease: %w", context.DeadlineExceeded)

// outOfTime is err of a call that had bctx, marked when the time of the call was over
// and ctx, which the call was made with, goes on.
func outOfTime(ctx, bctx context.Context, err error) error {
	if err == nil || bctx.Err() == nil || ctx.Err() != nil {
		return err
	}
	return fmt.Errorf("%w: %w", errOutOfTime, err)
}
