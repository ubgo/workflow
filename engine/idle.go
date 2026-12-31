package engine

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/ubgo/workflow/engine/backend"
)

// Idle is for tests: it returns when the worker has done everything that is due
// now and waits for something new. Use it in place of a sleep: start a run, call
// Idle, and look at the result, or move the fake clock and call it again.
//
// It looks for work once more after the call, so what was started before it is
// included. It does not wait for a run that no worker serves, nor for a schedule
// of a flow that has no version yet. When the worker cannot reach the backend it
// keeps waiting; when ctx ends, its error names what failed. Do not move the
// clock during the call: a jump past the lease of a run just claimed takes that
// lease away. With several workers use Engine.Idle.
func (w *Worker) Idle(ctx context.Context) error {
	w.e.wake.notify()
	_, err := w.idle(ctx)
	return err
}

// idle waits until the worker's loop is parked after a look that found
// nothing, with no change since that look began, and answers the count of
// wakes it had seen. The caller notifies first, so the look is a new one. It
// asks for another look only when the loop is parked and nothing else will
// wake it: a wake too many would leave a look under way when idle returns.
func (w *Worker) idle(ctx context.Context) (saw uint64, err error) {
	for {
		looped := w.looped.changed() // before the state is read: no change is missed
		w.mu.Lock()
		s := w.state
		wakes := w.e.wake.count()
		parked := s.parked && s.sawWake == wakes && s.sawFreed == w.freed.count()
		w.mu.Unlock()
		switch {
		case s.ended: // a worker whose Start returned has nothing to wait for
			return wakes, nil
		case parked && s.quiet:
			return wakes, nil
		case parked && s.running == 0: // the look failed, or ended runs itself; on a fake clock no poll comes
			w.e.wake.notify()
		}
		select {
		case <-ctx.Done():
			if s.failed != nil {
				return 0, fmt.Errorf("%w: the worker's last look for work failed: %w", context.Cause(ctx), s.failed)
			}
			return 0, context.Cause(ctx)
		case <-looped:
		}
	}
}

// Idle is Worker.Idle for all workers of the engine: it returns when every one
// of them has nothing to do at the same moment, so work that one worker makes
// for another is included.
func (e *Engine) Idle(ctx context.Context) error {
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

// listen runs the backend's notifier until ctx ends. A failure, a panic
// included, is logged and Listen is called again after one poll.
func (w *Worker) listen(ctx context.Context) {
	n, err := backend.As[backend.Notifier](w.e.be, backend.CapNotify)
	if err != nil {
		return
	}
	for ctx.Err() == nil {
		err := guard("Listen", func() error { return n.Listen(ctx, w.e.Wake) })
		if ctx.Err() != nil {
			return
		}
		w.e.logf(slog.LevelWarn, "the backend's notifier stopped; listening again after one poll", "err", err)
		t := w.e.opt.clock.NewTimer(w.e.opt.poll)
		select {
		case <-ctx.Done():
		case <-t.C():
		}
		t.Stop()
	}
}
