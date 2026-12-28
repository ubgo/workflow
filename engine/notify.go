package engine

import (
	"context"
	"log/slog"
)

// Notifier is the optional ability CapNotify names: a backend that hears
// when another process may have made work due (Postgres LISTEN/NOTIFY, Redis
// pub/sub). Listen blocks until ctx ends and calls wake each time; an error
// before ctx ends is logged and Listen is called again after one poll.
// Polling stays the fallback, so a lost notification costs at most one poll
// (design 6.2.1, 6.6).
type Notifier interface {
	Listen(ctx context.Context, wake func()) error
}

// Wake wakes this process's workers and Idle waiters at once, as a local
// start does: for an app that started a run in its own transaction
// (StartTx) and has committed it.
func (e *Engine) Wake() { e.wake.Notify() }

// listen runs the backend's notifier until ctx ends. A failure, a panic
// included, is logged and Listen is called again after one poll.
func (w *Worker) listen(ctx context.Context) {
	n, ok := w.e.be.(Notifier)
	if !ok || !w.e.Has(CapNotify) {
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
