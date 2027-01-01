package recorder

import (
	"cmp"
	"time"

	"github.com/ubgo/workflow"
)

// MergeRun is how a run write lands on the row a store holds (nil: none).
//
// Fields that name the run (Flow, Key, Labels, Source, the input) are filled
// once and never replaced; Created is filled once and corrected by any copy.
// The status and what goes with it (Status, Err, Ended, Output, Version,
// Instance, Generation, Attempt, Copied, Synced) are taken from the write
// when it is ahead of the row, as below. A notice writes Generation, Attempt
// and Copied as unknown, whatever it holds: only a copy sets them, since a
// notice can be late or lost and its numbers would then be the wrong ones. A
// notice that lands clears Synced, Generation and Attempt, so the next pass of
// the Reconciler copies the run again; Trimmed is the store's.
//
// An id may be used again once the engine has pruned its run. A copy that was created at
// another time than the copy the row took is of such a later run: when it is ahead it
// replaces what names the run too, and the input, and when it is not it changes nothing.
// The calls of the first run stay until retention drops them, each with its own Instance.
//
// A copy is the engine's state, so its output replaces the row's even when it
// is empty; a done notice, which never has one, keeps the row's. The engine
// keeps no end time for a failed or changed run, so a copy that stopped with
// no Ended keeps the row's when the row holds the same stop: the same status,
// instance, generation and error, and the same attempt. A row a notice made
// does not know its generation and attempt, so those are not compared there,
// and of the error only the message.
//
// These rules say whether a write is ahead of the row, so that the history
// always comes to the engine's state:
//
//  1. A copy is the engine's state when it was read: it lands whenever it was
//     read no earlier than the last copy the row took, whatever the status.
//  2. A notice never lands over a copy read at or after it (its At against the
//     row's Copied).
//  3. A notice after the copy the row holds lands: the engine moved on.
//  4. Between two notices, an ended run (done, cancelled) is ahead of a
//     stopped one that may run again (failed, changed), which is ahead of a
//     live one; at an equal status the clock decides (At), and a tie goes to
//     the write.
//
// Rules 1 and 2 refuse nothing when the row's copy is later than the writer's
// own clock (RunWrite.Wrote): that copy came from a clock running ahead, and
// refusing would freeze the row until every other clock caught up. A write
// without Wrote is refused as they say.
//
// Clocks differ across replicas, and a notice writes no generation or
// attempt, so a notice can briefly win where it should not (a late notice of
// an earlier attempt, a resume that notices never told), and a copy from a
// slow pass can briefly hide a newer notice. Either way the row no longer
// matches the engine, so the next pass of the Reconciler copies it again: the
// history converges to the engine rather than freezing on a wrong state.
func MergeRun(old *Run, w RunWrite) Run {
	isCopy := w.Kind == FromCopy
	if !isCopy {
		w.Generation, w.Attempt, w.Copied = 0, 0, time.Time{}
	}
	if old == nil {
		w.Trimmed, w.Calls = false, nil
		return w.Run
	}
	r := *old
	r.Calls = nil
	if isLater(r, w) {
		if !ahead(w, r) {
			return r
		}
		r.Flow, r.Key, r.Source, r.Labels, r.Created = "", "", "", nil, time.Time{}
		r.Input, r.InputSize, r.InputCodec = nil, 0, ""
	}
	once(&r.Flow, w.Flow)
	once(&r.Key, w.Key)
	once(&r.Source, w.Source)
	if r.Labels == nil {
		r.Labels = w.Labels
	}
	if !w.Created.IsZero() && (r.Created.IsZero() || isCopy) {
		r.Created = w.Created
	}
	if r.InputSize == 0 && w.InputSize > 0 {
		r.Input, r.InputSize, r.InputCodec = w.Input, w.InputSize, w.InputCodec
	}
	if w.Status == "" || !ahead(w, r) {
		return r
	}
	if isCopy && w.Ended.IsZero() && sameStop(r, w.Run) {
		w.Ended = r.Ended
	}
	r.Status, r.At, r.Err, r.Ended = w.Status, w.At, w.Err, w.Ended
	r.Generation, r.Attempt, r.Synced = w.Generation, w.Attempt, w.Synced
	fillInt(&r.Version, w.Version)
	fill(&r.Instance, w.Instance)
	if isCopy {
		r.Copied = w.Copied
	}
	if isCopy || w.OutputSize > 0 || w.Status != workflow.StatusDone {
		r.Output, r.OutputSize, r.OutputCodec = w.Output, w.OutputSize, w.OutputCodec
	}
	return r
}

// isLater reports whether the copy w is of another run than the one the row r took a copy
// of. Only a copy has the engine's time of creation, which a run keeps for good.
func isLater(r Run, w RunWrite) bool {
	return w.Kind == FromCopy && !r.Copied.IsZero() && !w.Created.IsZero() && !r.Created.IsZero() && !w.Created.Equal(r.Created)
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

// ahead reports whether the status of a write w lands on the row r, by the
// rules that MergeRun lists.
func ahead(w RunWrite, r Run) bool {
	switch {
	case r.Status == "":
		return true
	case w.Kind == FromCopy:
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
func skewed(r Run, w RunWrite) bool { return !w.Wrote.IsZero() && r.Copied.After(w.Wrote) }

// fromCopy reports whether the row's status is the last copy it took.
func fromCopy(r Run) bool { return !r.Copied.IsZero() && r.At.Equal(r.Copied) }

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
// the write replaces the row when it is ahead; a row kept learns the write's
// Seq when it had none. A finished call is ahead of an unfinished one, then
// more tries and snoozes of fewer, then a write read from the journal (it has
// a Seq) of a notice; only between two notices the clock decides (At).
func MergeCall(old *Call, w Call) Call {
	if old == nil {
		return w
	}
	if !callAhead(w, *old) {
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

// callAhead reports whether a call write w is ahead of the row r, by the
// rules that MergeCall lists.
func callAhead(w, r Call) bool {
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
