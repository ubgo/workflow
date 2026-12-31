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
		if set.Unbegun && st.BodyNew {
			st.BodyStarted, st.BodyNew = time.Time{}, false
		}
		if set.Abandon {
			return st.giveBack(tx, set)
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
		st.NeedsKey = nil
		st.Token++ // late writes of this pass are refused from here on
		if !st.Operator {
			st.LastPass = set.Now
		}
		st.Operator = false
		if set.Progress != nil {
			st.Progress = set.Progress
		}
		status := set.Status
		st.BodyKeyed = st.BodyKeyed || set.BodyKeyed
		st.BodyUnsure = st.BodyUnsure || set.BodyUnsure && !(set.Status == RunFailed && set.BodyDefinite)
		if st.CancelAsked && status != RunDone {
			status = RunCancelled
		}
		st.Err, st.Output, st.Anchor, st.Waits, st.DueAt = set.Err, nil, "", nil, time.Time{}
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
		}
		return end(tx, st, RunCancelled, set.Now)
	case RunFailed:
		st.Status, st.Anchor = RunFailed, set.Anchor
		st.saveBodyTry(set)
		return deliverEnd(tx, st, set.Now)
	case RunChanged:
		st.Status, st.ChangedAt = RunChanged, set.Now
		return markParent(tx, st, set.Now)
	case RunWaiting:
		return st.park(tx, set)
	case RunQueued:
		if set.Continue != nil {
			return continueAs(tx, st, *set.Continue, set.Now)
		}
		st.saveBodyTry(set)
		st.Status, st.DueAt = RunQueued, set.DueAt
	}
	return nil
}

// park leaves the run waiting, unless what it waits for cannot come (a child
// stopped as changed, and so does this run) or came during the pass.
func (st *RunState) park(tx Tx, set Settlement) error {
	if child, why := st.changedChild(set.Waits); child != "" {
		if err := st.stopFor(tx, child, why, set.Now); err != nil {
			return err
		}
		return markParent(tx, st, set.Now)
	}
	st.Status, st.DueAt, st.Waits = RunWaiting, set.DueAt, set.Waits
	if st.Wake {
		st.Status, st.DueAt, st.Waits = RunQueued, set.Now, nil
	}
	return nil
}

// settles are the statuses a pass may leave a run in.
var settles = []RunStatus{RunDone, RunCancelled, RunFailed, RunChanged, RunWaiting, RunQueued}

// giveBack ends a pass that settled nothing: the run is due again, and since
// nobody died its running calls are not counted as reclaimed. An operator
// gives the run back as it was.
func (st *RunState) giveBack(tx Tx, set Settlement) error {
	st.Token++
	if st.Operator {
		st.Operator = false
		return nil
	}
	st.LastPass = set.Now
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
	st.Status, st.DueAt, st.Held, st.Wake, st.Waits = RunQueued, due, false, false, nil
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
	st.Status, st.Ended, st.CancelAsked, st.Waits, st.DueAt = status, now, false, nil, time.Time{}
	if status == RunCancelled {
		st.Anchor = ""
	}
	why := EventLine{Msg: "cancelled with its parent", Code: LineCancelledWithParent}
	if err := cancelChildren(tx, st, st.Instance, st.Children, false, why, now); err != nil {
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

// cancelRun is a cancel request: a run no pass holds ends at once, a running
// one stops at its next chance, unless its lease is over (its worker is dead):
// then it ends too, and its token moves on, so nothing the old worker sends
// later is taken.
func cancelRun(tx Tx, st *RunState, now time.Time, over bool) error {
	switch {
	case st.Status.Ended():
		return nil
	case st.Status == RunRunning && !over:
		st.CancelAsked = true
		return nil
	}
	if st.Status != RunFailed { // why it failed stays on its page
		st.Err = nil
	}
	if st.Status == RunRunning {
		st.noteDeadPass(now)
	}
	st.Token++
	return end(tx, st, RunCancelled, now)
}

// cancelChildren asks each live child of links, which the generation instance
// names started, to stop. all includes the
// detached ones, as a reset does: it runs their call again.
func cancelChildren(tx Tx, st *RunState, instance string, links []ChildLink, all bool, why EventLine, now time.Time) error {
	for _, l := range links {
		if l.Detached && !all {
			continue
		}
		child, err := tx.Run(l.Run)
		if err != nil {
			return err
		}
		if child == nil || child.Status.Ended() || !child.isStartedBy(st.Run, instance, l.Record) {
			continue
		}
		if err := cancelRun(tx, child, now, false); err != nil {
			return err
		}
		st.noteLine(now, EventLine{Msg: fmt.Sprintf("child %s %s", l.Run, why.Msg), Code: why.Code})
	}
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
	why := EventLine{Msg: "cancelled with its generation", Code: LineCancelledWithGeneration}
	if err := cancelChildren(tx, st, st.Instance, st.Children, false, why, now); err != nil {
		return err
	}
	raises := st.declined(0)
	st.moveFrom(0, true, true, st.Children, now).Offerable = true
	raise(st, raises)
	st.Children = nil
	st.Generation++
	st.Instance = c.Instance
	st.Input, st.InputCodec, st.Writer = c.Input, c.Codec, c.Writer
	st.PrevPin = st.Pin
	st.Pin = NextPin(st.Pin, c.Target, c.ContinueFrom)
	st.Version = st.Pin
	st.Err = nil
	st.startFresh(now)
	return nil
}

// startFresh makes the run due now with no result and no body count.
func (st *RunState) startFresh(now time.Time) {
	st.restartClocks(now)
	st.Status, st.DueAt, st.Waits, st.Wake = RunQueued, now, nil, false
	st.Held, st.NeedsKey = false, nil
	st.Output, st.Err, st.Anchor, st.Ended, st.ChangedBy = nil, nil, "", time.Time{}, ""
	st.BodyTries, st.BodySnoozes, st.BodyReclaims, st.BodyDefinite, st.BodyStarted = 0, 0, 0, false, time.Time{}
	st.BodyKeyed, st.BodyUnsure, st.BodyNew, st.BodyCut, st.Refused = false, false, false, false, false
}
