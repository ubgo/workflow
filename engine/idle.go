package engine

import (
	"context"
	"fmt"
	"slices"
)

// Idle returns once the worker has looked for work after Idle was called,
// found nothing to claim and nothing to fire, with no error and no pass
// running, and waits for the next change or poll: everything due by the
// backend's clock that it serves has run, and no look of its loop is under
// way. So a test may move a fake clock after it; a clock that jumps past a
// claim under way takes the lease of the run it claims with it. It is the
// barrier tests wait on instead of a quiet window. A look that failed says
// nothing about what is due, so Idle waits for the next; when ctx ends first,
// its error names what failed. A run no worker serves and a tick of a flow
// with no version yet wait for a deploy, and Idle does not wait for them.
// With several workers, use Engine.Idle.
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

// Idle returns once every worker of the engine is idle (Worker.Idle) at the
// same moment: one whole round found each of them so while none of them
// claimed, fired or ended anything and nothing woke them. A pass of one
// worker may give work to another that was already asked.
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
