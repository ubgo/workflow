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
	PutRun(ctx context.Context, w Run) error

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

// MergeRun is how a run write lands on the row a store holds (nil: none).
//
// Fields that name the run (Flow, Key, Labels, Source, Created, the input)
// are filled once and never replaced. The status and what goes with it
// (Status, Err, Ended, Output, Version, Instance, Generation, Attempt) are
// taken from the write when it has a status seen no earlier than the row's
// (At): a stale notice never takes a run back. Synced is set by a write that
// has one; Trimmed is the store's.
func MergeRun(old *Run, w Run) Run {
	if old == nil {
		w.Trimmed = false
		w.Calls = nil
		return w
	}
	r := *old
	r.Calls = nil
	once(&r.Flow, w.Flow)
	once(&r.Key, w.Key)
	once(&r.Source, w.Source)
	if r.Labels == nil {
		r.Labels = w.Labels
	}
	if r.Created.IsZero() {
		r.Created = w.Created
	}
	if r.InputSize == 0 && w.InputSize > 0 {
		r.Input, r.InputSize, r.InputCodec = w.Input, w.InputSize, w.InputCodec
	}
	if w.Status != "" && !w.At.Before(r.At) {
		r.Status, r.At, r.Err, r.Ended = w.Status, w.At, w.Err, w.Ended
		fillInt(&r.Version, w.Version)
		fill(&r.Instance, w.Instance)
		fillInt(&r.Generation, w.Generation)
		fillInt(&r.Attempt, w.Attempt)
		if w.OutputSize > 0 || w.Status != workflow.StatusDone {
			r.Output, r.OutputSize, r.OutputCodec = w.Output, w.OutputSize, w.OutputCodec
		}
	}
	if w.Synced != "" {
		r.Synced = w.Synced
	}
	return r
}

// MergeCall is how a call write lands on the row a store holds (nil: none).
// A finished call is never taken back to unfinished; otherwise the write
// wins when it was seen no earlier than the row (At).
func MergeCall(old *Call, w Call) Call {
	if old == nil {
		return w
	}
	if old.Finished() && !w.Finished() {
		return *old
	}
	if w.At.Before(old.At) && !(w.Finished() && !old.Finished()) {
		return *old
	}
	if w.Seq == 0 {
		w.Seq = old.Seq
	}
	return w
}

// once sets an empty field.
func once(dst *string, v string) {
	if *dst == "" {
		*dst = v
	}
}

// fill replaces a field with a known value.
func fill(dst *string, v string) {
	if v != "" {
		*dst = v
	}
}

func fillInt(dst *int, v int) {
	if v != 0 {
		*dst = v
	}
}
