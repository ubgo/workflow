package engine

import (
	"context"
	"errors"
)

// errDrained stops a worker that drained.
var errDrained = errors.New("engine: the worker drained")

// Drain stops claiming, lets the running passes finish or park, and returns
// once they have; Start then returns nil. A pass that ctx interrupts is given
// back with no try counted.
func (w *Worker) Drain(ctx context.Context) error {
	w.mu.Lock()
	w.state.draining = true
	stop := w.stop
	w.mu.Unlock()
	w.waitPasses(ctx)
	if stop != nil {
		stop(errDrained)
	}
	// no bound: Drain returns once every pass has, and a stopped pass ends by
	// itself
	w.waitPasses(context.WithoutCancel(ctx))
	return ctx.Err()
}

// waitPasses returns once no pass runs and no claim is in flight, or when ctx
// ends. It reads the counts under the lock rather than waiting on passes: a
// claim in flight may still add to passes, and a WaitGroup must not gain a
// pass from zero while someone waits on it.
func (w *Worker) waitPasses(ctx context.Context) {
	for {
		w.mu.Lock()
		idle := w.state.running == 0 && w.state.claiming == 0
		freed, looped := w.freed.changed(), w.looped.changed()
		w.mu.Unlock()
		if idle {
			return
		}
		select {
		case <-freed:
		case <-looped:
		case <-ctx.Done():
			return
		}
	}
}
