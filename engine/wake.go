package engine

import "sync"

// waker tells everyone who waits that something changed: a run was started,
// signalled, settled or cancelled in this process. Wakes are coalesced: a
// change while nobody has looked yet is one wake.
type waker struct {
	mu sync.Mutex
	ch chan struct{}
}

func newWaker() *waker { return &waker{ch: make(chan struct{})} }

// C is closed at the next change.
func (w *waker) C() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.ch
}

// Notify wakes everyone waiting on C.
func (w *waker) Notify() {
	w.mu.Lock()
	defer w.mu.Unlock()
	close(w.ch)
	w.ch = make(chan struct{})
}
