package engine

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

// Idle is for tests: it returns when the worker has done everything that is due
// now and waits for something new. Use it in place of a sleep: start a run, call
// Idle, and look at the result, or move the fake clock and call it again.
//
// It looks for work once more after the call, so what was started before it is included.
// It does not wait for a run that no worker serves, nor for a schedule of a flow that has
// no version yet, nor for a run that is paused or waits for a limit. When the worker
// cannot reach the backend, or the tick of a schedule fails, it keeps waiting, with a short
// pause before each new try; when ctx ends, its error names what failed.
//
// Work that has to wait for its time is not due now. That is so for a call that failed and
// has a Retry, and for a run that the worker gave back, since the store refused a write, say:
// it is due after GiveBackDelay. On a fake clock that time comes only when the test moves the
// clock. So where such a thing may happen, move the clock in small steps, with an Idle after
// each: after one long jump a retry is late, and a timeout may be over.
//
// A worker that was not started yet is waited for too, so give a ctx that ends: the error
// then says that nobody started it. Do not move the clock during the call: a jump past the
// lease of a run just claimed takes that lease away. With several workers use Engine.Idle.
func (w *Worker) Idle(ctx context.Context) error {
	w.asked.Add(1)
	w.e.wake.notify()
	_, err := w.idle(ctx)
	return err
}

// idle waits until the worker's loop is parked after a look that found
// nothing, with no change since that look began, and answers the count of
// wakes it had seen. The caller notifies first, so the look is a new one. It
// asks for another look only when the loop is parked and nothing else will
// wake it: a wake too many would leave a look under way when idle returns. After a
// look that failed it waits a little first, or a backend that is down would be
// asked, and the log written to, without a pause.
func (w *Worker) idle(ctx context.Context) (saw uint64, err error) {
	for {
		w.mu.Lock()
		looped := w.looped.changed() // with the state, so it closes at the next change and at none before
		s := w.state
		wakes := w.e.wake.count()
		failed := cmp.Or(s.failed, s.unfired)
		parked := s.parked && s.sawWake == wakes && s.sawFreed == w.freed.count()
		w.mu.Unlock()
		switch {
		case s.ended: // a worker whose Start returned has nothing to wait for
			return wakes, nil
		case parked && s.quiet && !s.keeping && !s.firing && s.unfired == nil:
			return wakes, nil
		case parked && (s.firing || s.quiet && s.keeping): // the end of the round tells
		case parked && s.running == 0 && failed != nil: // on a fake clock no poll comes
			select {
			case <-ctx.Done(): // the error is made below
			case <-looped: // something else woke the loop
				continue
			case <-w.e.rest(idleAgain): // the pause of idle, in place of the one that grows
				w.asked.Add(1)
				w.e.wake.notify()
			}
		case parked && s.running == 0: // the look did not come to its end: a panic
			w.e.wake.notify()
		}
		select {
		case <-ctx.Done():
			switch {
			case !s.started:
				return 0, fmt.Errorf("%w: the worker was not started", context.Cause(ctx))
			case failed != nil:
				return 0, fmt.Errorf("%w: the worker's last look for work failed: %w", context.Cause(ctx), failed)
			}
			return 0, context.Cause(ctx)
		case <-looped:
		}
	}
}

// idleAgain is how long idle waits before it asks a worker whose look failed to look
// again.
const idleAgain = 10 * time.Millisecond

// Idle is Worker.Idle for all workers of the engine: it returns when every one
// of them has nothing to do at the same moment, so work that one worker makes
// for another is included. It waits also for a worker that was made and not
// started yet.
//
// Make the workers before the first Idle. With none made yet it returns at once, though work is
// due. An app that makes them in a goroutine of its own, as a function that serves does, has to
// say when it has: else the test moves the clock before a schedule is saved, and its first
// tick never comes.
//
// It knows nothing of other engines. Where two of them start runs or send signals to each
// other, call Idle on each in turn, one round more than the work goes back and forth.
func (e *Engine) Idle(ctx context.Context) error {
	e.mu.Lock()
	for _, w := range e.workers {
		w.asked.Add(1)
	}
	e.mu.Unlock()
	for {
		before := e.moves.Load()
		e.wake.notify()
		e.mu.Lock()
		ws := slices.Clone(e.workers)
		e.mu.Unlock()
		same := true
		first := e.wake.count()
		for _, w := range ws {
			saw, err := w.idle(ctx)
			if err != nil {
				return err
			}
			same = same && saw == first
		}
		if same && e.wake.count() == first && e.moves.Load() == before {
			return nil
		}
	}
}

// waker wakes everyone who waits for a change: a run was started, signalled,
// settled or cancelled in this process. A change while nobody has looked yet is
// one wake.
type waker struct {
	mu sync.Mutex
	ch chan struct{}
	n  uint64 // changes so far
}

func newWaker() *waker { return &waker{ch: make(chan struct{})} }

// changed is closed at the next change.
func (w *waker) changed() <-chan struct{} {
	ch, _ := w.next()
	return ch
}

// next is changed, with how many changes came before the one it waits for.
func (w *waker) next() (<-chan struct{}, uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ch, w.n
}

// count is how many changes there were.
func (w *waker) count() uint64 {
	_, n := w.next()
	return n
}

// notify wakes everyone waiting on changed.
func (w *waker) notify() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.n++
	close(w.ch)
	w.ch = make(chan struct{})
}

// Wake makes this process's workers look for work now and not at the next poll.
// Call it after the commit of a transaction that started a run (StartTx, Tx).
// Calling it too often costs one look at the backend each.
func (e *Engine) Wake() { e.wake.notify() }

// ear is an engine's one listener, which all its running workers share: a listener may hold
// a connection of the app's pool.
type ear struct {
	workers int                // that run
	stop    context.CancelFunc // ends the listener
	silent  chan struct{}      // closed when the listener has returned
}

// hear opens the engine's listener for a worker, unless another one runs and has opened it.
// The worker calls leave when it stops. The last one ends the listener, and what leave
// returns is closed when that has returned; for the others it is closed already.
func (e *Engine) hear(ctx context.Context) (leave func() <-chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ear.workers++; e.ear.workers == 1 {
		ctx, stop := context.WithCancel(context.WithoutCancel(ctx)) // it may outlive this worker
		silent := make(chan struct{})
		e.ear.stop, e.ear.silent = stop, silent
		go func() {
			defer close(silent)
			e.listen(ctx)
		}()
	}
	return sync.OnceValue(func() <-chan struct{} {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.ear.workers--; e.ear.workers > 0 {
			others := make(chan struct{})
			close(others)
			return others
		}
		e.ear.stop()
		return e.ear.silent
	})
}

// listen runs the backend's notifier until ctx ends. A failure, a panic
// included, is logged, once a minute at most, and Listen is called again after one poll.
func (e *Engine) listen(ctx context.Context) {
	n, err := backend.As[backend.Notifier](e.be, backend.CapNotify)
	if err != nil {
		return
	}
	var failed seldom
	for ctx.Err() == nil {
		err := guard("Listen", func() error { return n.Listen(ctx, e.Wake) })
		if ctx.Err() != nil {
			return
		}
		if leftOut, ok := failed.line(); ok {
			e.logf(slog.LevelWarn, "the backend's notifier stopped; listening again after each poll", "err", err, "left out", leftOut)
		}
		t := e.opt.clock.NewTimer(e.opt.poll)
		select {
		case <-ctx.Done():
		case <-t.C():
		}
		t.Stop()
	}
}
