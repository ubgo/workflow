package engine

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
)

// Query reads a page of runs.
func (e *Engine) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	qr, err := backend.As[backend.Querier](e.be, backend.CapQuery)
	if err != nil {
		return backend.RunPage{}, err
	}
	return qr.Query(ctx, q)
}

// cancelChunk is how many runs one CancelMatching of the backend cancels.
const cancelChunk = 500

// CancelMatching cancels up to q.Limit matching runs (0: every one), each as
// Cancel does, chunk by chunk, and tells the observers after each chunk.
func (e *Engine) CancelMatching(ctx context.Context, q backend.RunQuery) (int, error) {
	qr, err := backend.As[backend.Querier](e.be, backend.CapQuery)
	if err != nil {
		return 0, err
	}
	total, limit := 0, q.Limit
	for limit <= 0 || total < limit {
		q.Limit = cancelChunk
		if limit > 0 {
			q.Limit = min(cancelChunk, limit-total)
		}
		n, cs, err := qr.CancelMatching(ctx, q)
		total += n
		if n > 0 {
			e.wrote(cs)
		}
		if err != nil || n == 0 {
			return total, err
		}
	}
	return total, nil
}

// Pause stops claims of a queue or a flow; Unpause lets them go on.
func (e *Engine) Pause(ctx context.Context, t backend.PauseTarget) error {
	return e.setPaused(ctx, t, true)
}

// Unpause lets claims of a paused queue or flow go on.
func (e *Engine) Unpause(ctx context.Context, t backend.PauseTarget) error {
	return e.setPaused(ctx, t, false)
}

func (e *Engine) setPaused(ctx context.Context, t backend.PauseTarget, paused bool) error {
	p, err := backend.As[backend.Pauser](e.be, backend.CapPause)
	if err != nil {
		return err
	}
	if t.Queue != "" && t.Flow != "" {
		// a backend matches one or the other: both would pause nothing
		return fmt.Errorf("%w: a pause names a queue or a flow, not both", workflow.ErrMisuse)
	}
	if err := p.SetPaused(ctx, t, paused); err != nil {
		return err
	}
	e.wake.notify()
	return nil
}

// Paused lists the paused queues and flows.
func (e *Engine) Paused(ctx context.Context) ([]backend.PauseTarget, error) {
	p, err := backend.As[backend.Pauser](e.be, backend.CapPause)
	if err != nil {
		return nil, err
	}
	return p.Paused(ctx)
}

// Prune deletes up to n final runs that ended before the time.
func (e *Engine) Prune(ctx context.Context, before time.Time, n int) (int, error) {
	p, err := backend.As[backend.Pruner](e.be, backend.CapPrune)
	if err != nil {
		return 0, err
	}
	now, err := e.now(ctx)
	if err != nil {
		return 0, err
	}
	return p.Prune(ctx, backend.PruneRequest{Before: before, KeysBefore: e.keysBefore(now), N: n})
}

// keysBefore is when a run must have ended for a prune to forget its kept key.
func (e *Engine) keysBefore(now time.Time) time.Time {
	return now.Add(-e.opt.keptKeys)
}

// Nodes lists the worker processes seen within the window.
func (e *Engine) Nodes(ctx context.Context, within time.Duration) ([]backend.NodeInfo, error) {
	nk, err := backend.As[backend.NodeKeeper](e.be, backend.CapNodes)
	if err != nil {
		return nil, err
	}
	return nk.Nodes(ctx, within)
}

// Move pins a run that has not ended to another version: that version's
// body runs its next pass. It refuses a version no body of this engine, and
// no node live within the last minute, serves (ErrMisuse).
func (e *Engine) Move(ctx context.Context, ref workflow.RunRef, version int) error {
	mv, err := backend.As[backend.Mover](e.be, backend.CapMove)
	if err != nil {
		return err
	}
	row, err := e.target(ctx, ref, "move")
	if err != nil {
		return err
	}
	if err := e.servedSomewhere(ctx, row.Flow, version); err != nil {
		return err
	}
	if err := mv.Move(ctx, row.ID, version); err != nil {
		return err
	}
	e.wake.notify()
	return nil
}

// MoveMatching moves up to n runs of a flow pinned to one version, as Move
// does each.
func (e *Engine) MoveMatching(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
	mv, err := backend.As[backend.BulkMover](e.be, backend.CapMoveMatching)
	if err != nil {
		return 0, err
	}
	if err := e.servedSomewhere(ctx, f.Flow, version); err != nil {
		return 0, err
	}
	moved, err := mv.MoveMatching(ctx, f, version, n)
	if moved > 0 {
		e.wake.notify()
	}
	return moved, err
}

// servedSomewhere refuses a version that neither a body here nor a live node
// serves exactly, so a typo never strands a run.
func (e *Engine) servedSomewhere(ctx context.Context, flow string, version int) error {
	if _, here := e.bodies.exact(flow, version); here {
		return nil
	}
	return e.backend(ctx, "Nodes", func(ctx context.Context) error { return lookup.NeedLiveNode(ctx, e.be, flow, version) })
}
