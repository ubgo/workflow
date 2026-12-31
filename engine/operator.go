package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/journal"
)

// ErrMovedOn refuses a ResetAt whose run is no longer at the attempt and
// generation the caller read: the plan it previewed may not hold.
var ErrMovedOn = errors.New("engine: the run moved on since it was read")

// Get reads a run's row.
func (e *Engine) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	return lookup.Run(ctx, e.be, ref)
}

// Resume makes a changed or failed run due again as it stands (design
// 6.10). A plain job that failed is refused (ErrMisuse): start it again.
func (e *Engine) Resume(ctx context.Context, ref workflow.RunRef) error {
	row, err := e.target(ctx, ref, "resume")
	if err != nil {
		return err
	}
	cs, err := e.be.Resume(ctx, row.ID)
	if err != nil {
		return err
	}
	e.wake.Notify()
	e.noticeChanges(cs, "")
	return nil
}

// Reset starts the run's next attempt from one call, under an operator
// lease that the reset's own write ends.
func (e *Engine) Reset(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest) error {
	return e.reset(ctx, ref, req, nil)
}

// RunAt is the attempt and generation a run was at when a caller read it;
// a zero field is not checked.
type RunAt struct {
	Attempt    int
	Generation int
}

// ResetAt is Reset of a run that must still be at the attempt and generation
// the caller read (a preview's PlanReset): otherwise ErrMovedOn and nothing
// changes. The check is made under the operator lease, so no claim, pass or
// other reset moves the run between the check and the reset's write.
func (e *Engine) ResetAt(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest, at RunAt) error {
	return e.reset(ctx, ref, req, &at)
}

func (e *Engine) reset(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest, at *RunAt) error {
	row, err := e.target(ctx, ref, "reset")
	if err != nil {
		return err
	}
	lease, err := e.be.AcquireForOperator(ctx, row.ID)
	if err != nil {
		return err
	}
	if err := e.stillAt(ctx, row.ID, at); err != nil {
		e.giveBackOperator(ctx, row.ID, lease)
		return err
	}
	if req.Now.IsZero() {
		if req.Now, err = e.now(ctx); err != nil {
			e.giveBackOperator(ctx, row.ID, lease)
			return err
		}
	}
	cs, err := e.be.Reset(ctx, row.ID, lease, req)
	if err != nil {
		e.giveBackOperator(ctx, row.ID, lease)
		return err
	}
	e.wake.Notify()
	e.noticeChanges(cs, "")
	return nil
}

// stillAt reads the run under the operator lease and refuses it when it is
// no longer where at says.
func (e *Engine) stillAt(ctx context.Context, id workflow.RunID, at *RunAt) error {
	if at == nil || *at == (RunAt{}) {
		return nil
	}
	row, err := e.be.Get(ctx, workflow.RunRef{ID: id})
	if err != nil {
		return err
	}
	if at.Attempt != 0 && row.Attempt != at.Attempt || at.Generation != 0 && row.Generation != at.Generation {
		return fmt.Errorf("%w: run %s is at attempt %d, generation %d", ErrMovedOn, id, row.Attempt, row.Generation)
	}
	return nil
}

// giveBackOperator ends an operator lease whose change failed, the run left
// as it was. It has ten seconds of its own: the change may have failed because
// the caller's ctx ended, whose values (a trace) still go with it.
func (e *Engine) giveBackOperator(ctx context.Context, run workflow.RunID, lease journal.Lease) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, _ = e.be.Settle(ctx, lease, journal.Settlement{Run: run, Abandon: true})
}

// PlanReset previews a reset without changing anything: what runs again and
// which effects have no key. Where Reset would refuse, it returns the same error:
// a running run (journal.ErrLeaseLost), a cancelled one (ErrRunEnded), a done one
// whose key another run has now (ErrExists), a child whose parent took its end
// (ErrMisuse).
func (e *Engine) PlanReset(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest) (journal.ResetPlan, error) {
	vw, ok := e.be.(backend.Viewer)
	if !ok || !e.Has(backend.CapView) {
		return journal.ResetPlan{}, backend.Unsupported(backend.CapView)
	}
	row, err := e.target(ctx, ref, "plan a reset") // refused where Reset is
	if err != nil {
		return journal.ResetPlan{}, err
	}
	if err := e.resettable(ctx, row); err != nil {
		return journal.ResetPlan{}, err
	}
	v, err := vw.View(ctx, row.ID)
	if err != nil {
		return journal.ResetPlan{}, err
	}
	return journal.PlanReset(v, req, func(id workflow.RunID) (journal.View, error) { return vw.View(ctx, id) })
}

// resettable refuses the runs that a backend gives to no operator, for what the
// history of a run does not show: a running run, and a done one whose key names
// another run now.
func (e *Engine) resettable(ctx context.Context, row backend.RunRow) error {
	if row.Status == journal.RunRunning {
		return fmt.Errorf("%w: run %s is running: cancel it, or wait for it to park", journal.ErrLeaseLost, row.ID)
	}
	if row.Status != journal.RunDone || row.Key == "" {
		return nil
	}
	now, err := e.be.Get(ctx, workflow.RunRef{Flow: row.Flow, Key: row.Key})
	switch {
	case errors.Is(err, workflow.ErrNotFound):
		return nil
	case err != nil:
		return err
	case now.ID == row.ID, now.Status.Ended() && !now.KeepKey && !now.LibraryKey && now.Instance != "": // its last run, which gave the key up; one with no Instance is pruned, and its key is kept
		return nil
	}
	return fmt.Errorf("%w: run %s holds key %q now", workflow.ErrExists, now.ID, row.Key)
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
	p, ok := e.be.(backend.Pauser)
	if !ok || !e.Has(backend.CapPause) {
		return backend.Unsupported(backend.CapPause)
	}
	if t.Queue != "" && t.Flow != "" {
		// a backend matches one or the other: both would pause nothing
		return fmt.Errorf("%w: a pause names a queue or a flow, not both", workflow.ErrMisuse)
	}
	if err := p.SetPaused(ctx, t, paused); err != nil {
		return err
	}
	e.wake.Notify()
	return nil
}

// Paused lists the paused queues and flows.
func (e *Engine) Paused(ctx context.Context) ([]backend.PauseTarget, error) {
	p, ok := e.be.(backend.Pauser)
	if !ok || !e.Has(backend.CapPause) {
		return nil, backend.Unsupported(backend.CapPause)
	}
	return p.Paused(ctx)
}

// Query reads a page of runs.
func (e *Engine) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	qr, ok := e.be.(backend.Querier)
	if !ok || !e.Has(backend.CapQuery) {
		return backend.RunPage{}, backend.Unsupported(backend.CapQuery)
	}
	return qr.Query(ctx, q)
}

// cancelChunk is how many runs one CancelMatching of the backend cancels.
const cancelChunk = 500

// CancelMatching cancels up to q.Limit matching runs (0: every one), each as
// Cancel does, chunk by chunk, and tells the observers after each chunk.
func (e *Engine) CancelMatching(ctx context.Context, q backend.RunQuery) (int, error) {
	qr, ok := e.be.(backend.Querier)
	if !ok || !e.Has(backend.CapQuery) {
		return 0, backend.Unsupported(backend.CapQuery)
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
			e.wake.Notify()
			e.noticeChanges(cs, "")
		}
		if err != nil || n == 0 {
			return total, err
		}
	}
	return total, nil
}

// Prune deletes up to n final runs that ended before the time.
func (e *Engine) Prune(ctx context.Context, before time.Time, n int) (int, error) {
	p, ok := e.be.(backend.Pruner)
	if !ok || !e.Has(backend.CapPrune) {
		return 0, backend.Unsupported(backend.CapPrune)
	}
	now, err := e.now(ctx)
	if err != nil {
		return 0, err
	}
	return p.Prune(ctx, backend.PruneRequest{Before: before, KeysBefore: e.keysBefore(now), N: n})
}

// Nodes lists the worker processes seen within the window.
func (e *Engine) Nodes(ctx context.Context, within time.Duration) ([]backend.NodeInfo, error) {
	nk, ok := e.be.(backend.NodeKeeper)
	if !ok || !e.Has(backend.CapNodes) {
		return nil, backend.Unsupported(backend.CapNodes)
	}
	return nk.Nodes(ctx, within)
}

// keysBefore is when a run must have ended for a prune to forget its kept key.
func (e *Engine) keysBefore(now time.Time) time.Time {
	if e.opt.keptKeys <= 0 {
		return time.Time{}
	}
	return now.Add(-e.opt.keptKeys)
}

// Move pins a run that has not ended to another version: that version's
// body runs its next pass. It refuses a version no body of this engine, and
// no node live within the last minute, serves (ErrMisuse).
func (e *Engine) Move(ctx context.Context, ref workflow.RunRef, version int) error {
	mv, ok := e.be.(backend.Mover)
	if !ok || !e.Has(backend.CapMove) {
		return backend.Unsupported(backend.CapMove)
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
	e.wake.Notify()
	return nil
}

// MoveMatching moves up to n runs of a flow pinned to one version, as Move
// does each.
func (e *Engine) MoveMatching(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
	mv, ok := e.be.(backend.BulkMover)
	if !ok || !e.Has(backend.CapMoveMatching) {
		return 0, backend.Unsupported(backend.CapMoveMatching)
	}
	if err := e.servedSomewhere(ctx, f.Flow, version); err != nil {
		return 0, err
	}
	moved, err := mv.MoveMatching(ctx, f, version, n)
	if moved > 0 {
		e.wake.Notify()
	}
	return moved, err
}

// servedSomewhere refuses a version that neither a body here nor a live node
// serves exactly, so a typo never strands a run.
func (e *Engine) servedSomewhere(ctx context.Context, flow string, version int) error {
	e.mu.Lock()
	_, here := e.defs[flow][version]
	e.mu.Unlock()
	if here {
		return nil
	}
	return e.backend(ctx, "Nodes", func(ctx context.Context) error { return lookup.NeedLiveNode(ctx, e.be, flow, version) })
}
