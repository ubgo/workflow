package engine

import (
	"context"
	"log/slog"
	"sync"

	"github.com/ubgo/workflow/engine/backend"
)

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
