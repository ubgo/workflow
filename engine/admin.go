package engine

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
)

// Query lists runs by flow, status, labels and end time, one page at a time.
// Give the Next of a page as After of the next query; it is empty on the last
// page. It returns ErrUnsupported when the backend cannot query
// (backend.CapQuery).
func (e *Engine) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	qr, err := backend.As[backend.Querier](e.be, backend.CapQuery)
	if err != nil {
		return backend.RunPage{}, err
	}
	return qr.Query(ctx, q)
}

// cancelChunk is how many runs one CancelMatching of the backend cancels.
const cancelChunk = 500

// CancelMatching cancels the runs that match q, up to q.Limit of them, or all
// when it is 0, and returns how many it cancelled or asked to stop. Each one
// ends as with Cancel. It works in parts of 500, so when it returns an error,
// the runs counted so far are cancelled and calling it again continues. It
// returns ErrUnsupported when the backend cannot query (backend.CapQuery).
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

// Pause keeps workers from taking runs of a queue or a flow until Unpause. Use
// it when a service those runs need is down. Runs can still be started, and
// passes that run already finish. It holds for every process and stays after a
// restart. Pausing twice is no error. It returns ErrMisuse for a target that
// names both a queue and a flow, and ErrUnsupported when the backend cannot
// pause (backend.CapPause).
func (e *Engine) Pause(ctx context.Context, t backend.PauseTarget) error {
	return e.setPaused(ctx, t, true)
}

// Unpause lets workers take the runs of a paused queue or flow again. A target
// that is not paused is no error. Its errors are those of Pause.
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

// Paused lists the paused queues and flows. It returns ErrUnsupported when the
// backend cannot pause (backend.CapPause).
func (e *Engine) Paused(ctx context.Context) ([]backend.PauseTarget, error) {
	p, err := backend.As[backend.Pauser](e.be, backend.CapPause)
	if err != nil {
		return nil, err
	}
	return p.Paused(ctx)
}

// Prune deletes up to n runs that are done or cancelled and ended before the
// given time, with their histories, and returns how many. Most programs set
// Retention instead, and the workers do it. A child stays while its parent
// exists, so call it until it returns 0 to delete everything that may go. The
// key of a run started with KeepKey stays for KeptKeys. It returns
// ErrUnsupported when the backend cannot prune (backend.CapPrune).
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

// Nodes lists the workers that gave a sign of life within the given time, with
// the flow versions each one runs. A worker that stopped cleanly is not in it.
// It returns ErrUnsupported when the backend keeps no list (backend.CapNodes).
func (e *Engine) Nodes(ctx context.Context, within time.Duration) ([]backend.NodeInfo, error) {
	nk, err := backend.As[backend.NodeKeeper](e.be, backend.CapNodes)
	if err != nil {
		return nil, err
	}
	return nk.Nodes(ctx, within)
}

// Move pins a run that has not ended to another version of its flow: the body of
// that version runs its next pass. Use it for a run whose old code has a bug or
// is gone. The new code must fit the history of the run, else the run stops as
// changed; replay the history first (workflowtest.Replay).
//
// It returns ErrMisuse for a version that no body here and no worker seen in the
// last minute serves, ErrRunEnded for a run that has ended, ErrNotFound when
// there is none, and ErrUnsupported when the backend cannot move runs
// (backend.CapMove).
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

// MoveMatching moves up to n runs of one flow and version, each as Move does,
// and returns how many. Call it until it returns 0. With MoveFilter.NoRecords it
// moves only runs that saved nothing yet, which fit every version. It returns
// ErrMisuse for a version nobody serves, and ErrUnsupported when the backend
// cannot do it (backend.CapMoveMatching).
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
