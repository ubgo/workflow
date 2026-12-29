package engine

import "sync"

// waker tells everyone who waits that something changed: a run was started,
// signalled, settled or cancelled in this process. Wakes are coalesced: a
// change while nobody has looked yet is one wake.
type waker struct {
	mu sync.Mutex
	ch chan struct{}
	n  uint64 // changes so far
}

func newWaker() *waker { return &waker{ch: make(chan struct{})} }

// C is closed at the next change.
func (w *waker) C() <-chan struct{} {
	ch, _ := w.next()
	return ch
}

// next is C, with how many changes came before the one it waits for.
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

// Notify wakes everyone waiting on C.
func (w *waker) Notify() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.n++
	close(w.ch)
	w.ch = make(chan struct{})
}
