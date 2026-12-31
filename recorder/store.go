package recorder

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
)

// Store keeps the history. The Recorder and the Reconciler write through it;
// apps read from it.
//
// The rules every implementation keeps (recordertest.StoreSuite checks
// them):
//
//   - Every write is an upsert: PutRun merges by MergeRun, PutCalls by
//     MergeCall, so a write repeated, or a stale write that arrives late,
//     lands on one row and never takes a newer state back.
//   - Calls may be written before their run: Run returns the run with every
//     call kept for its id once the run row exists.
//   - Reads return copies.
//   - Run returns workflow.ErrNotFound for a run the store does not hold.
//   - Runs orders by Created, newest first, then ID descending, and pages
//     with an opaque cursor; it checks the query with Query.Check.
//
// Methods may be called concurrently.
type Store interface {
	// PutRun merges one run write.
	PutRun(ctx context.Context, w RunWrite) error

	// PutCalls merges call writes of one run, in one write where the store
	// can.
	PutCalls(ctx context.Context, run workflow.RunID, calls []Call) error

	// Heads reads what the Reconciler compares, for the ids the store holds.
	Heads(ctx context.Context, ids []workflow.RunID) (map[workflow.RunID]Head, error)

	// Run reads one run with its calls.
	Run(ctx context.Context, id workflow.RunID) (Run, error)

	// Runs reads a page of runs, without their calls.
	Runs(ctx context.Context, q Query) (Page, error)

	// Prune applies a retention at now (Retention says how).
	Prune(ctx context.Context, now time.Time, r Retention) (PruneResult, error)
}
