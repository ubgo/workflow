package journal

import "time"

// The methods here are the only code that changes the status of a run that
// exists. Each sets every field that belongs to the new status, so a status
// never keeps what the one before it left behind.

// due makes the run wait for a pass at the given time, which may be past. What it
// waited for, how it stopped and a give-back until later are over.
func (st *RunState) due(at time.Time) {
	st.Status, st.DueAt = RunQueued, at
	st.Waits, st.Wake, st.Held = nil, false, false
	st.Err, st.Anchor, st.ChangedBy = nil, "", ""
}

// dueAgain makes a run that stood failed or changed due now as it stands: no
// timeout counts the time it stood.
func (st *RunState) dueAgain(now time.Time) {
	st.restartClocks(now)
	st.due(now)
	st.TimeoutFrom = now
}

// startPass marks the run as held by a pass, not an operator: a signal of an
// earlier pass and a give-back until later are used up.
func (st *RunState) startPass() {
	st.Status = RunRunning
	st.Operator = false
	st.Wake = false
	st.Held = false
}

// park leaves the run waiting for waits, and due at the given time at the
// latest; the zero time says that only a signal makes it due.
func (st *RunState) park(due time.Time, waits []Waiting) {
	st.Status, st.DueAt, st.Waits = RunWaiting, due, waits
	st.Err, st.Anchor = nil, ""
}

// stopFailed leaves the run failed with err. anchor is the call a reset starts
// from by default, "" for none.
func (st *RunState) stopFailed(err *SavedError, anchor string) {
	st.Status, st.Err, st.Anchor = RunFailed, err, anchor
	st.DueAt, st.Waits = time.Time{}, nil
}

// stopChanged leaves the run changed with err. by is the child that stopped it,
// "" when its own code did.
func (st *RunState) stopChanged(now time.Time, by RunID, err *SavedError) {
	st.Status = RunChanged
	st.ChangedAt = now
	st.ChangedBy = by
	st.Err = err
	st.DueAt, st.Waits = time.Time{}, nil
}

// close leaves the run done or cancelled, for good. The error of a cancelled run
// stays: it says why its last try failed.
func (st *RunState) close(status RunStatus, now time.Time) {
	st.Status, st.Ended = status, now
	st.CancelAsked, st.DueAt, st.Waits = false, time.Time{}, nil
	if status == RunCancelled {
		st.Anchor = ""
	}
}

// startFresh makes the run due now with no result and no body count. What the
// failed tries of its body said stays on its page (BodyErrs).
func (st *RunState) startFresh(now time.Time) {
	st.restartClocks(now)
	st.due(now)
	st.Output = nil
	st.Ended = time.Time{}
	st.NeedsKey = nil
	st.Refused = false
	st.bodyState = bodyState{}
}

// restartClocks moves the deadline of each open Call on by the time the run
// stood changed: nothing could run then, so no timeout ran either.
func (st *RunState) restartClocks(now time.Time) {
	since := st.ChangedAt
	st.ChangedAt = time.Time{}
	stood := now.Sub(since)
	if since.IsZero() || stood <= 0 {
		return
	}
	for k, c := range st.Calls {
		if r := c.Record; r.Kind == KindCall && !r.Finished() && !r.WakeAt.IsZero() {
			r.WakeAt = r.WakeAt.Add(stood)
			st.Calls[k] = st.stored(r, c.Input)
		}
	}
}
