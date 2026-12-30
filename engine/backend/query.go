package backend

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Lister is the optional ability CapLive names: the replay gate's sample.
type Lister interface {
	// Live lists up to n runs of a flow pinned to a version that have not
	// ended (the runs Versions counts), by run id.
	Live(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error)
	// Done lists up to n runs of a flow pinned to a version that ended done
	// and are not pruned, the last ended first. It is asked once a release, so
	// it may read all of them.
	Done(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error)
}

// Viewer is the optional ability CapView names: a whole run with its
// history, for package engine/history and an admin page.
type Viewer interface {
	View(ctx context.Context, id workflow.RunID) (journal.View, error)
}

// RunQuery selects runs.
type RunQuery struct {
	Flow     string
	Statuses []workflow.RunStatus
	Labels   map[string]string
	After    workflow.RunID // a page starts after this id
	Limit    int
	// EndedBefore, when set, keeps only runs whose end time is set and before
	// it: a run with no end time never matches, and a failed or changed run has
	// none, since a person can still continue it (admin's checked prune reads
	// only its candidates).
	EndedBefore time.Time
}

// RunPage is one page of a query.
type RunPage struct {
	Runs []RunRow
	Next workflow.RunID // "": the last page
}

// Querier is the optional ability CapQuery names.
type Querier interface {
	Query(ctx context.Context, q RunQuery) (RunPage, error)
	// CancelMatching cancels up to Limit matching runs, each as Cancel does,
	// and answers how many it cancelled or asked to cancel. A matching run
	// that ended, or that has the request already, is passed over and takes
	// no place in the limit, so 0 means nothing is left to cancel. One call is
	// one chunk, and it answers that chunk's status changes.
	CancelMatching(ctx context.Context, q RunQuery) (int, []journal.Change, error)
}

// Pruner is the optional ability CapPrune names.
type Pruner interface {
	// Prune deletes up to N final runs (done or cancelled) that ended before
	// Before, with their records; a kept key keeps its row (flow, key,
	// run id, the start input's fingerprint and the final status) until it
	// may be forgotten (KeysBefore). It never deletes a run with no end time
	// (fail-safe: a row whose end is unknown stays), nor a child while its
	// parent's run exists, whatever either's status and age: a parent that is
	// reset asks for its children again. So a tree goes from its root down,
	// and a call that deleted a parent may answer less than N while children
	// are left for the next.
	Prune(ctx context.Context, req PruneRequest) (int, error)
}

// PruneRequest says what one Prune may delete.
type PruneRequest struct {
	Before time.Time // runs that ended before it
	// KeysBefore forgets the kept keys of pruned runs that ended before it
	// (KeptKeys); zero: none. A key the library made for a call or a body
	// (NewRun.MadeBy) is kept while the run that made it exists, and until
	// that run's own end is before KeysBefore: asked for again under a
	// forgotten key, the other run would be made, and pay, a second time.
	KeysBefore time.Time
	N          int // how many runs at most
}
