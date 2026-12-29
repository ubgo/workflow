package engine

import (
	"context"
	"fmt"
	"slices"
)

// Idle returns once the worker has run a full step that found nothing to
// claim and nothing to fire, with no error and no pass running, after Idle
// was called: everything due by the backend's clock that it serves has run.
// It is the barrier tests wait on instead of a quiet window. A step that
// failed says nothing about what is due, so Idle waits for the next; when ctx
// ends first, its error names what failed. A run no worker serves and a tick
// of a flow with no version yet wait for a deploy, and Idle does not wait for
// them. With several workers, use Engine.Idle.
func (w *Worker) Idle(ctx context.Context) error {
	w.mu.Lock()
	from := w.state.steps
	w.mu.Unlock()
	// ch is taken before every wake, so a step that ends between the wake and
	// the wait still closes it: no lost wakeup on a fake clock, where no poll
	// comes to wake the loop again.
	ch := w.looped.C()
	w.e.wake.Notify()
	for {
		w.mu.Lock()
		quiet := w.state.quiet > from+1 // a step under way when Idle was called may have missed what came just before
		quiet = quiet || w.state.ended  // a worker whose Start returned has nothing to wait for
		failed := w.state.failed
		w.mu.Unlock()
		if quiet {
			return nil
		}
		select {
		case <-ctx.Done():
			if failed != nil {
				return fmt.Errorf("%w: the worker's last look for work failed: %w", context.Cause(ctx), failed)
			}
			return context.Cause(ctx)
		case <-ch:
			ch = w.looped.C()
			w.e.wake.Notify() // on a fake clock no poll comes: ask for the next step
		}
	}
}

// Idle returns once one whole round over the engine's workers found every one
// of them idle (Worker.Idle) while none of them claimed, fired or ended
// anything: a pass of one worker may give work to another that was already
// asked.
func (e *Engine) Idle(ctx context.Context) error {
	for {
		before := e.moves.Load()
		e.mu.Lock()
		ws := slices.Clone(e.workers)
		e.mu.Unlock()
		for _, w := range ws {
			if err := w.Idle(ctx); err != nil {
				return err
			}
		}
		if e.moves.Load() == before {
			return nil
		}
	}
}
