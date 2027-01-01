package backend

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Lister is the interface of CapLive: runs of one version, to save their
// histories before a release (history.WriteLive).
type Lister interface {
	// Live lists up to n runs of a flow pinned to a version that have not ended,
	// failed and changed ones included, by run id.
	Live(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error)
	// Done lists up to n done runs of a flow pinned to a version, the last ended
	// first. It is asked once for a release, so it may read all of them.
	Done(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error)
}

// Viewer is the interface of CapView: whole histories, for package
// engine/history, an admin page and a preview of a reset.
type Viewer interface {
	// View returns a run with everything saved for it. It returns ErrNotFound when
	// there is no such run.
	View(ctx context.Context, id workflow.RunID) (journal.View, error)
}

// RunQuery selects runs: those that match every field that is set. The zero
// value selects all.
type RunQuery struct {
	Flow     string               // the name of the flow; "": every flow
	Statuses []workflow.RunStatus // one of these; none: every status
	Labels   map[string]string    // all of these labels, with these values
	After    workflow.RunID       // only runs with a higher id: the Next of the page before
	Limit    int                  // how many at most; 0: all of them; below 0: none
	// EndedBefore keeps only runs that ended before this time. A failed or
	// changed run has not ended, since a person can still continue it, so it
	// never matches.
	EndedBefore time.Time
}

// RunPage is one page of a query, by run id.
type RunPage struct {
	Runs []RunRow       // by run id, the lowest first
	Next workflow.RunID // the After of the next page; "": this is the last one
}

// DamagedError names the rows that a call could not read: for Query and CancelMatching
// the ids of runs, for ListSchedules flow/name of schedules, for a call that needs the
// row of a flow the name of the flow. What it came with holds for all the others. A call
// about one run that needs such a row fails with it too (errors.As). A newer release
// wrote the row, which that release reads, or it is damaged. Such a schedule starts
// nothing until somebody declares it again with a higher Revision, puts it as an
// operator or deletes it. Put again it goes on, also when it was paused and the damage is
// in that mark.
type DamagedError struct {
	Names []string // the rows, each once
	Err   error    // why, for each of them
}

// Error names the first ten and says why.
func (e *DamagedError) Error() string {
	const most = 10
	names := strings.Join(e.Names[:min(most, len(e.Names))], ", ")
	if len(e.Names) > most {
		names += ", ..."
	}
	return fmt.Sprintf("backend: %d rows cannot be read (%s): %v", len(e.Names), names, e.Err)
}

// Unwrap returns Err.
func (e *DamagedError) Unwrap() error { return e.Err }

// Querier is the interface of CapQuery: lists of runs, and cancelling by a query.
type Querier interface {
	// Query returns one page of the runs that match q. When it cannot read some of
	// them it returns the others, with their Next, and a *DamagedError.
	Query(ctx context.Context, q RunQuery) (RunPage, error)
	// CancelMatching cancels up to q.Limit runs that match q, each as Cancel does.
	// A run is judged by all of q at the moment of its cancel, with nothing between:
	// one that was resumed or reset since it was found stays. It returns
	// how many it cancelled or asked to stop, and their changes. A run
	// that has ended, or that was asked already, does not count, so 0 means that
	// nothing is left to cancel. With a Limit below 0 it cancels none and returns 0.
	// A run it cannot read, or that has such a parent or child, stays as it is and
	// stops no other: the count and the changes then come with a *DamagedError. Any other
	// error comes with those of the runs it cancelled before it. It then names no run that it
	// could not read: the next call does.
	CancelMatching(ctx context.Context, q RunQuery) (int, []journal.Change, error)
}

// Pruner is the interface of CapPrune: deleting old runs.
type Pruner interface {
	// Prune deletes up to req.N done or cancelled runs that ended before
	// req.Before, with all that was saved for them, and returns how many. A run
	// without an end time stays. A child stays while the run of its parent exists,
	// however old it is, since a reset of the parent may ask for it again. But when
	// the generation or attempt that started the child was deleted from the parent's
	// history, nothing asks for it any more, and it goes by its own age. The undo of a
	// run (NewRun.UndoOf) stays while that run exists, for it is the only note that
	// something was given back. A run on which an undo began after its end
	// (journal.BeginRequest.Undone) is as old as the last one (journal.RunState.AgesFrom), so
	// that a second undo finds what the first left. So a call may delete a run and return less than N while
	// those that stayed with it are left for the next call. A run that an operator holds
	// (AcquireForOperator) stays until the lease is over: the reset that follows must
	// find it.
	//
	// With the last run that names a limit key goes the cap that code declared for the
	// key; one that SetLimit or a MaxOf answer stored stays.
	//
	// The key of a run started with KeepKey stays, with the run's id, final status
	// and the fingerprint of its input, until req.KeysBefore allows to forget it.
	Prune(ctx context.Context, req PruneRequest) (int, error)
}

// PruneRequest says what one Prune may delete.
type PruneRequest struct {
	Before time.Time // only runs that ended before this time
	// KeysBefore also forgets the kept keys of pruned runs that ended before it;
	// zero: none. The key of a run that another run made (NewRun.MadeBy) stays
	// while that other run exists, and until the end of that one too is before
	// KeysBefore. Otherwise the other run, tried again, would make it, and pay for
	// it, a second time.
	KeysBefore time.Time
	N          int // how many runs at most
}
