package journal

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// Settle implements RunLock.
func (s *Store) Settle(ctx context.Context, lease Lease, set Settlement) ([]Change, error) {
	defer s.release(set.Run, lease) // also when the write failed: the pass is over
	if set.Now.IsZero() {
		set.Now = s.opt.Now()
	}
	return s.change(ctx, func(tx Tx) error {
		st, err := find(tx, set.Run)
		if err != nil {
			return err
		}
		if !st.isLeasedBy(lease) {
			return ErrLeaseLost
		}
		over, err := passEnd(tx, set.Now)
		if err != nil {
			return err
		}
		if set.Unbegun && st.BodyNew {
			st.BodyStarted, st.BodyNew = time.Time{}, false
		}
		if set.Abandon {
			return st.giveBack(tx, set, over)
		}
		if !slices.Contains(settles, set.Status) { // before the first change
			return fmt.Errorf("%w: a run cannot settle %q", ErrMisuse, set.Status)
		}
		if st.Operator && set.Status != RunCancelled {
			return fmt.Errorf("%w: an operator's lease ends with a Reset or a cancel, not %s", ErrMisuse, set.Status)
		}
		if st.Status.Ended() { // an operator may hold a done run, for a reset
			return fmt.Errorf("%w: run %s", ErrRunEnded, st.Run)
		}
		st.NeedsKey, st.SlowWrites = nil, 0
		st.Token++ // late writes of this pass are refused from here on
		if !st.Operator {
			st.LastPass = over
		}
		st.Operator = false
		if set.Progress != nil {
			st.Progress, st.ProgressCodec = set.Progress, set.ProgressCodec
		}
		status := set.Status
		no := set.Status == RunFailed && set.BodyDefinite // this try did nothing
		if !set.BodyKeyed && st.hasOpenBodyKey() {        // it asked nothing under the key, so its no speaks for this try alone
			set.BodyDefinite = false
		}
		if set.Status == RunDone || set.Continue != nil { // BodyUnsure is still that of the tries before this one
			st.BodyTwice = st.BodyUnsure || !set.BodyKeyed && st.hasOpenBodyKey()
		}
		st.BodyKeyed = st.BodyKeyed || set.BodyKeyed
		st.BodyUnsure = st.BodyUnsure || set.BodyUnsure && !no
		if st.CancelAsked && status != RunDone {
			status = RunCancelled
		}
		st.Err = set.Err
		st.Output = nil
		st.Anchor = ""
		st.Waits = nil
		st.DueAt = time.Time{}
		return st.leave(tx, status, set)
	})
}

// leave puts the run in the status its pass ended with and tells the runs above
// and below it. status is not set.Status when a cancel was asked for meanwhile.
func (st *RunState) leave(tx Tx, status RunStatus, set Settlement) error {
	switch status {
	case RunDone:
		st.Output, st.OutputCodec, st.OutputWriter = set.Output, set.Codec, set.Writer
		return end(tx, st, RunDone, set.Now)
	case RunCancelled:
		if set.Status == RunFailed { // cancelled while its last try failed: a reset of its parent asks how
			st.saveBodyTry(set)
			st.sayWhatIsLeft()
		}
		return end(tx, st, RunCancelled, set.Now)
	case RunFailed:
		st.stopFailed(set.Err, set.Anchor)
		st.saveBodyTry(set)
		st.sayWhatIsLeft()
		return deliverEnd(tx, st, set.Now)
	case RunChanged:
		st.stopChanged(set.Now, "", set.Err)
		return markParent(tx, st, set.Now)
	case RunWaiting:
		return st.leaveWaiting(tx, set)
	case RunQueued:
		if set.Continue != nil {
			return continueAs(tx, st, *set.Continue, set.Now)
		}
		st.saveBodyTry(set)
		st.due(set.DueAt)
	}
	return nil
}

// leaveWaiting parks the run, unless what it waits for cannot come (a child
// stopped as changed, and so does this run) or came during the pass.
func (st *RunState) leaveWaiting(tx Tx, set Settlement) error {
	if child, why := st.changedChild(set.Waits); child != "" {
		if err := st.stopFor(tx, child, why, set.Now); err != nil {
			return err
		}
		return markParent(tx, st, set.Now)
	}
	if st.Wake {
		st.due(set.Now)
		return nil
	}
	st.park(set.DueAt, set.Waits)
	return nil
}

// settles are the statuses a pass may leave a run in.
var settles = []RunStatus{RunDone, RunCancelled, RunFailed, RunChanged, RunWaiting, RunQueued}

// giveBack ends a pass that settled nothing: the run is due again, and since
// nobody died its running calls are not counted as reclaimed. An operator
// gives the run back as it was. over is when the pass ended (passEnd).
func (st *RunState) giveBack(tx Tx, set Settlement, over time.Time) error {
	st.Token++
	if st.Operator {
		st.Operator = false
		return nil
	}
	st.LastPass = over
	if set.TooSlow {
		st.SlowWrites++
	}
	st.BodyKeyed = st.BodyKeyed || set.BodyKeyed
	st.BodyUnsure = st.BodyUnsure || set.BodyUnsure
	st.BodyCut = st.BodyCut || set.BodyUnsure || set.BodyKeyed // either says that a plain job's body began
	if st.CancelAsked {
		st.Err = nil
		return end(tx, st, RunCancelled, set.Now)
	}
	for _, k := range set.NeedsKey {
		if !slices.Contains(st.NeedsKey, k) {
			st.NeedsKey = append(st.NeedsKey, k)
		}
	}
	due := set.Now
	if set.Unbegun && !st.DueAt.IsZero() && st.DueAt.Before(due) {
		due = st.DueAt // it did nothing with its turn, so it keeps its place in the queue
	}
	st.due(due)
	if set.DueAt.After(set.Now) {
		st.DueAt, st.Held = set.DueAt, true
	}
	return nil
}

// saveBodyTry saves how a plain job's try ended.
func (st *RunState) saveBodyTry(set Settlement) {
	st.BodyTries, st.BodySnoozes, st.BodyDefinite = set.BodyTries, set.BodySnoozes, set.BodyDefinite
	st.BodyCut = false
	if set.BodyErr != nil {
		st.BodyErrs = append(st.BodyErrs, *set.BodyErr)
		if n := len(st.BodyErrs); n > MaxTryErrs {
			st.BodyErrs = st.BodyErrs[n-MaxTryErrs:]
		}
	}
}

// end closes a run for good: done or cancelled. Its end goes to its parent,
// and each child still live gets a cancel request unless it is detached.
func end(tx Tx, st *RunState, status RunStatus, now time.Time) error {
	was := st.Status
	st.close(status, now)
	if err := cancelAttached(tx, st, EventLine{Msg: "cancelled with its parent", Code: LineCancelledWithParent}, now); err != nil {
		return err
	}
	if was == RunChanged {
		if err := unmark(tx, st, now); err != nil {
			return err
		}
	}
	if err := wakeWaitingParents(tx, st, now); err != nil {
		return err
	}
	return deliverEnd(tx, st, now)
}

// cancelRun is a cancel request: a run no pass holds ends at once, a running one
// stops at its next chance. One that ended stays as it is.
func cancelRun(tx Tx, st *RunState, now time.Time) error {
	if st.Status == RunRunning {
		st.CancelAsked = true
		return nil
	}
	return endCancelled(tx, st, now)
}

// endCancelled is cancelRun for a caller who knows that no worker is alive on the
// run, because its lease is over or its process is gone: a running one ends at
// once too, and its token moves on, so nothing the old worker sends later is
// taken.
func endCancelled(tx Tx, st *RunState, now time.Time) error {
	if st.Status.Ended() {
		return nil
	}
	if st.Status != RunFailed { // why it failed stays on its page
		st.Err = nil
	}
	if st.Status == RunRunning {
		if err := st.noteDeadPass(tx, now); err != nil {
			return err
		}
	}
	st.Token++
	return end(tx, st, RunCancelled, now)
}

// cancelAttached asks each live child of the current generation to stop, but not
// the detached ones. why is the line on the run's page, after the child's name.
func cancelAttached(tx Tx, st *RunState, why EventLine, now time.Time) error {
	var ours []ChildLink
	for _, l := range st.Children {
		if !l.Detached {
			ours = append(ours, l)
		}
	}
	return cancelAll(tx, st, st.Instance, ours, why, now)
}

// cancelAll asks each live child of links to stop, the detached ones too, as a
// reset does: it runs their call again. instance names the generation that
// started them.
func cancelAll(tx Tx, st *RunState, instance string, links []ChildLink, why EventLine, now time.Time) error {
	live, err := liveOf(tx, links)
	if err != nil {
		return err
	}
	for _, l := range live { // one may end with another before it, so each is looked at
		if err := cancelChild(tx, st, instance, l, why, now); err != nil {
			return err
		}
	}
	return nil
}

// cancelChild asks a child to stop, and says so on the run's page. A child that
// ended, or that a later attempt started again, is left alone.
func cancelChild(tx Tx, st *RunState, instance string, l ChildLink, why EventLine, now time.Time) error {
	child, err := tx.Run(l.Run)
	if err != nil {
		return err
	}
	if child == nil || child.Status.Ended() || !child.isStartedBy(st.Run, instance, l.Record) {
		return nil
	}
	if err := cancelRun(tx, child, now); err != nil {
		return err
	}
	st.noteLine(now, EventLine{Msg: fmt.Sprintf("child %s %s", l.Run, why.Msg), Code: why.Code})
	return nil
}

// isStartedBy reports whether the child's current attempt belongs to this
// record of the parent: a child a later attempt started again is not an
// earlier attempt's to cancel.
func (st *RunState) isStartedBy(parent RunID, instance, record string) bool {
	if st.Parent == nil || st.Parent.Run != parent {
		return false
	}
	a, ok := ParseAddress(st.Parent.Address)
	return ok && a.Instance == instance && a.Key == record
}

// continueAs ends the generation and starts the next one: the old records
// and the signals their waits took become history, every signal no wait took
// moves along, and the run is due now.
func continueAs(tx Tx, st *RunState, c Continue, now time.Time) error {
	if err := cancelAttached(tx, st, EventLine{Msg: "cancelled with its generation", Code: LineCancelledWithGeneration}, now); err != nil {
		return err
	}
	raises := st.declined(false)
	st.moveFrom(archiveOptions{DropSignals: true, Continues: true, Children: st.Children}, now)
	raise(st, raises)
	st.Children = nil
	next := NextPin(st.Pin, c.Target, c.ContinueFrom)
	st.StateGeneration = StateGeneration{
		Instance:   c.Instance,
		Generation: st.Generation + 1,
		Input:      c.Input,
		InputCodec: c.Codec,
		Writer:     c.Writer,
		Pin:        next,
		Version:    next,
		PrevPin:    st.Pin,
	}
	st.startFresh(now)
	return nil
}
