package recorder

import (
	"cmp"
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
// taken from the write when it is ahead of the row (Ahead): a stale write
// never takes a run back, whichever clock stamped it. Synced is set only
// with a status that landed, so a copy that lost is made again; Trimmed is
// the store's.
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
	if w.Status == "" || !Ahead(w, r) {
		return r
	}
	r.Status, r.At, r.Err, r.Ended = w.Status, w.At, w.Err, w.Ended
	fillInt(&r.Version, w.Version)
	fill(&r.Instance, w.Instance)
	fillInt(&r.Generation, w.Generation)
	fillInt(&r.Attempt, w.Attempt)
	if w.OutputSize > 0 || w.Status != workflow.StatusDone {
		r.Output, r.OutputSize, r.OutputCodec = w.Output, w.OutputSize, w.OutputCodec
	}
	if w.Synced != "" {
		r.Synced = w.Synced
	}
	return r
}

// Ahead reports whether a status write w is later than the row r's status.
// Writer clocks are never compared across writers first, since replicas'
// clocks differ:
//
//  1. When both carry the engine's progress (an Attempt, which only writes
//     read from the journal have), the later (Generation, Attempt) wins.
//  2. Then the status: an ended run (done, cancelled) is ahead of a stopped
//     one that may run again (failed, changed), which is ahead of a live one.
//  3. At an equal status, a write read from the journal wins over a notice.
//  4. Only between two notices of an equal status does the clock decide
//     (At), and a tie goes to the write.
func Ahead(w, r Run) bool {
	if r.Status == "" {
		return true
	}
	if known(w) && known(r) {
		if c := cmp.Or(cmp.Compare(w.Generation, r.Generation), cmp.Compare(w.Attempt, r.Attempt)); c != 0 {
			return c > 0
		}
	}
	if c := cmp.Compare(rank(w.Status), rank(r.Status)); c != 0 {
		return c > 0
	}
	if known(w) {
		return true
	}
	if known(r) {
		return false
	}
	return !w.At.Before(r.At)
}

// known reports whether a write carries the engine's progress: the
// Reconciler's do, an Observer's notice does not.
func known(r Run) bool { return r.Attempt > 0 }

// rank orders run statuses within one attempt.
func rank(s workflow.RunStatus) int {
	switch {
	case s.Ended():
		return 2
	case s.Stopped():
		return 1
	}
	return 0
}

// MergeCall is how a call write lands on the row a store holds (nil: none):
// the write replaces the row when it is ahead (CallAhead); a row kept learns
// the write's Seq when it had none.
func MergeCall(old *Call, w Call) Call {
	if old == nil {
		return w
	}
	if !CallAhead(w, *old) {
		r := *old
		if r.Seq == 0 {
			r.Seq = w.Seq
		}
		return r
	}
	if w.Seq == 0 {
		w.Seq = old.Seq
	}
	return w
}

// CallAhead reports whether a call write w is later than the row r: a
// finished call over an unfinished one, then more tries and snoozes, then a
// write read from the journal (it has a Seq) over a notice, and only between
// two notices the clock (At).
func CallAhead(w, r Call) bool {
	if wf, rf := w.Finished(), r.Finished(); wf != rf {
		return wf
	}
	if c := cmp.Compare(w.Tries+w.Snoozes, r.Tries+r.Snoozes); c != 0 {
		return c > 0
	}
	if (w.Seq != 0) != (r.Seq != 0) {
		return w.Seq != 0
	}
	return !w.At.Before(r.At)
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
