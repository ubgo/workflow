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

// DamagedRunsError names the runs of a page that Query could not read, or that
// CancelMatching could not cancel for that reason. What it came with holds for all the
// others. A call about one run that needs such a row fails with it too (errors.As). A
// newer release wrote such a run, which that release reads, or its row is damaged.
type DamagedRunsError struct {
	IDs []workflow.RunID // by run id, the lowest first
	Err error            // why, for each of them
}

// Error names the runs and says why.
func (e *DamagedRunsError) Error() string {
	return fmt.Sprintf("backend: %d runs cannot be read (%s): %v", len(e.IDs), idList(e.IDs), e.Err)
}

// Unwrap returns Err.
func (e *DamagedRunsError) Unwrap() error { return e.Err }

// idList is the ids as text, the first few when they are many.
func idList(ids []workflow.RunID) string {
	const most = 10
	var b strings.Builder
	for i, id := range ids {
		if i == most {
			return b.String() + ", ..."
		}
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(string(id))
	}
	return b.String()
}

// Querier is the interface of CapQuery: lists of runs, and cancelling by a query.
type Querier interface {
	// Query returns one page of the runs that match q. When it cannot read some of
	// them it returns the others, with their Next, and a *DamagedRunsError.
	Query(ctx context.Context, q RunQuery) (RunPage, error)
	// CancelMatching cancels up to q.Limit runs that match q, each as Cancel does,
	// and returns how many it cancelled or asked to stop, and their changes. A run
	// that has ended, or that was asked already, does not count, so 0 means that
	// nothing is left to cancel. With a Limit below 0 it cancels none and returns 0.
	// A run it cannot read, or that has such a parent or child, stays as it is and
	// stops no other: the count and the changes then come with a *DamagedRunsError.
	CancelMatching(ctx context.Context, q RunQuery) (int, []journal.Change, error)
}

// Pruner is the interface of CapPrune: deleting old runs.
type Pruner interface {
	// Prune deletes up to req.N done or cancelled runs that ended before
	// req.Before, with all that was saved for them, and returns how many. A run
	// without an end time stays. A child stays while the run of its parent exists,
	// however old it is, since a reset of the parent may ask for it again; so a
	// call may delete a parent and return less than N while its children are left
	// for the next call. A run that an operator holds (AcquireForOperator) stays
	// until the lease is over: the reset that follows must find it.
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
