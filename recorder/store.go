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
// Fields that name the run (Flow, Key, Labels, Source, the input) are filled
// once and never replaced; Created is filled once and corrected by any copy.
// The status and what goes with it (Status, Err, Ended, Output, Version,
// Instance, Generation, Attempt, Copied, Synced) are taken from the write
// when it is ahead of the row (Ahead). A notice writes Generation and
// Attempt as unknown (0), whatever it holds: only a copy sets them, since a
// notice can be late or lost and its numbers would then be the wrong ones. A
// notice that lands clears Synced and those two, so the next pass of the
// Reconciler copies the run again; Trimmed is the store's.
//
// A copy is the engine's state, so its output replaces the row's even when it
// is empty; a done notice, which never has one, keeps the row's. The engine
// keeps no end time for a failed or changed run, so a copy that stopped with
// no Ended keeps the row's when the row holds the same stop: the same status,
// instance, generation and error, and the same attempt. A row a notice made
// does not know its generation and attempt, so those are not compared there,
// and of the error only the message.
func MergeRun(old *Run, w Run) Run {
	if !isCopy(w) {
		w.Generation, w.Attempt = 0, 0
	}
	if old == nil {
		w.Trimmed, w.Calls, w.Wrote = false, nil, time.Time{}
		return w
	}
	r := *old
	r.Calls, r.Wrote = nil, time.Time{}
	once(&r.Flow, w.Flow)
	once(&r.Key, w.Key)
	once(&r.Source, w.Source)
	if r.Labels == nil {
		r.Labels = w.Labels
	}
	if !w.Created.IsZero() && (r.Created.IsZero() || isCopy(w)) {
		r.Created = w.Created
	}
	if r.InputSize == 0 && w.InputSize > 0 {
		r.Input, r.InputSize, r.InputCodec = w.Input, w.InputSize, w.InputCodec
	}
	if w.Status == "" || !Ahead(w, r) {
		return r
	}
	if isCopy(w) && w.Ended.IsZero() && sameStop(r, w) {
		w.Ended = r.Ended
	}
	r.Status, r.At, r.Err, r.Ended = w.Status, w.At, w.Err, w.Ended
	r.Generation, r.Attempt, r.Synced = w.Generation, w.Attempt, w.Synced
	fillInt(&r.Version, w.Version)
	fill(&r.Instance, w.Instance)
	if isCopy(w) {
		r.Copied = w.Copied
	}
	if isCopy(w) || w.OutputSize > 0 || w.Status != workflow.StatusDone {
		r.Output, r.OutputSize, r.OutputCodec = w.Output, w.OutputSize, w.OutputCodec
	}
	return r
}

// sameStop reports whether the copy w is of the stop the row r holds.
func sameStop(r, w Run) bool {
	if !w.Status.Stopped() || r.Status != w.Status || r.Instance != w.Instance {
		return false
	}
	var was, is Error
	if r.Err != nil {
		was = *r.Err
	}
	if w.Err != nil {
		is = *w.Err
	}
	if fromCopy(r) {
		return r.Generation == w.Generation && r.Attempt == w.Attempt && was == is
	}
	// a notice words an empty error, and adds the status to the codes
	return is.Msg == "" || was.Msg == is.Msg
}

// Ahead reports whether a status write w lands on the row r's status, so
// the history always comes to the engine's state:
//
//  1. A copy (Copied set) is the engine's state when it was read: it lands
//     whenever it was read no earlier than the last copy the row took,
//     whatever the status.
//  2. A notice never lands over a copy read at or after it (At against the
//     row's Copied).
//
// Neither refusal holds when the row's copy is later than the writer's own
// clock (Wrote): that copy came from a clock running ahead, and refusing
// would freeze the row until every other clock caught up. A write without
// Wrote is refused as above.
//  3. A notice after the copy the row holds lands: the engine moved on.
//  4. Between two notices, an ended run (done, cancelled) is ahead of a
//     stopped one that may run again (failed, changed), which is ahead of a
//     live one; at an equal status the clock decides (At), and a tie goes to
//     the write.
//
// Clocks differ across replicas, and a notice writes no generation or
// attempt, so a notice can briefly win where it should not (a late notice of
// an earlier attempt, a resume that notices never told), and a copy from a
// slow pass can briefly hide a newer notice. Either way the row no longer matches the
// engine, so the next pass of the Reconciler copies it again: the history
// converges to the engine rather than freezing on a wrong state.
func Ahead(w, r Run) bool {
	switch {
	case r.Status == "":
		return true
	case isCopy(w):
		return !w.Copied.Before(r.Copied) || skewed(r, w)
	case !r.Copied.IsZero() && !w.At.After(r.Copied) && !skewed(r, w):
		return false
	case fromCopy(r):
		return true
	}
	if c := cmp.Compare(rank(w.Status), rank(r.Status)); c != 0 {
		return c > 0
	}
	return !w.At.Before(r.At)
}

// skewed reports whether the row's copy is later than the writer's clock.
func skewed(r, w Run) bool { return !w.Wrote.IsZero() && r.Copied.After(w.Wrote) }

// isCopy reports whether a write is the Reconciler's copy of the engine.
func isCopy(w Run) bool { return !w.Copied.IsZero() }

// fromCopy reports whether the row's status is the last copy it took.
func fromCopy(r Run) bool { return isCopy(r) && r.At.Equal(r.Copied) }

// rank orders run statuses between two notices. Every live status ranks
// alike: created (journal.RunCreated) with queued, running and waiting.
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
