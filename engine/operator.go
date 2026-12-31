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

// ErrMovedOn is returned by ResetAt when the run is no longer at the attempt and
// generation the caller read, so the plan it showed may no longer be right.
// Nothing was changed: read the run again, plan again, and ask again.
var ErrMovedOn = errors.New("engine: the run moved on since it was read")

// Cancel stops a run for good. A run that waits, is queued, failed or changed
// ends at once. One that runs gets a request: its pass is stopped and the run
// ends as cancelled soon after, unless it finished in the meantime. Its children
// that are not detached are cancelled too. Asking twice is no error.
//
// It returns ErrRunEnded when the run is done or cancelled already, ErrNotFound
// when there is no such run, and ErrMisuse for a ref by a key that is not kept.
func (e *Engine) Cancel(ctx context.Context, ref workflow.RunRef) error {
	row, err := e.target(ctx, ref, "cancel")
	if err != nil {
		return err
	}
	cs, err := e.be.Cancel(ctx, row.ID)
	if err != nil {
		return err
	}
	e.wrote(cs) // no change for a run its pass holds: that pass ends it and says so
	return nil
}

// Resume lets a failed or changed run continue from where it stopped, with
// everything it saved kept. Use it after you fixed what made it stop: an outage,
// or a deploy whose code did not fit. To do a part of it again, use Reset.
//
// It returns ErrMisuse for a plain job, which has no place to continue from
// (start it again), and for a child whose parent already used its failure;
// ErrRunEnded for a run that has ended; and ErrNotFound when there is none.
func (e *Engine) Resume(ctx context.Context, ref workflow.RunRef) error {
	row, err := e.target(ctx, ref, "resume")
	if err != nil {
		return err
	}
	cs, err := e.be.Resume(ctx, row.ID)
	if err != nil {
		return err
	}
	e.wrote(cs)
	return nil
}

// Reset runs a part of a run again: it keeps the results saved before the call
// that req.From names, and that call and all after it are made again. Look at
// PlanReset first: calls that already paid or sent something are made a second
// time, and only their keys keep the other side from doing it twice.
//
// It returns ErrLeaseLost while a worker or another operator holds the run
// (cancel it, or wait), ErrRunEnded for a cancelled run, ErrExists when another
// run holds the key by now, and ErrMisuse for a request that does not fit the
// run, with a text that says what would.
func (e *Engine) Reset(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest) error {
	return e.reset(ctx, ref, req, nil)
}

// RunAt is the attempt and generation a run was at when the caller read it
// (RunRow.Attempt, RunRow.Generation). A field that is 0 is not checked.
type RunAt struct {
	Attempt    int
	Generation int
}

// ResetAt is Reset for a run that a person looked at first: it returns
// ErrMovedOn, and changes nothing, when the run is no longer at the attempt and
// generation in at. Use it when a page shows a plan and a button carries it out.
// Nothing can move the run between the check and the reset. Its other errors are
// those of Reset.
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
	e.wrote(cs)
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

// PlanReset says what a Reset with the same request would do, and changes
// nothing: which calls run again, and which of them have an effect outside that
// has no key. Show it to the person who decides. It needs a backend that can
// show histories (ErrUnsupported, backend.CapView). Where Reset would refuse, it
// returns the same error: for a running run (journal.ErrLeaseLost), a cancelled
// one (ErrRunEnded), a done one whose key another run has now (ErrExists), and a
// child whose parent took its end (ErrMisuse).
func (e *Engine) PlanReset(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest) (journal.ResetPlan, error) {
	vw, err := backend.As[backend.Viewer](e.be, backend.CapView)
	if err != nil {
		return journal.ResetPlan{}, err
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

// target is lookup.Run for what acts on the run or waits for it. A key that
// is not kept is refused: the run the caller means may have ended, and a later
// one may hold its key by now.
func (e *Engine) target(ctx context.Context, ref workflow.RunRef, what string) (backend.RunRow, error) {
	row, err := lookup.Run(ctx, e.be, ref)
	if err == nil && ref.ID == "" && row.Instance == "" { // pruned: its key is kept, its row no longer says so
		return backend.RunRow{}, prunedRun(row)
	}
	if err == nil && ref.ID == "" && !row.KeepKey && !row.LibraryKey {
		return backend.RunRow{}, fmt.Errorf("%w: %s by the key %q, which is not kept, so a later run may hold it by now: use the run's id, or start the run with KeepKey", workflow.ErrMisuse, what, ref.Key)
	}
	return row, err
}

// prunedRun is the answer about a run of which only the kept key is left.
func prunedRun(row backend.RunRow) error {
	return fmt.Errorf("%w: run %s ended as %s, and its history is pruned", workflow.ErrRunEnded, row.ID, row.Status)
}
