package journal

import "time"

// startFresh makes the run due now with no result and no body count.
func (st *RunState) startFresh(now time.Time) {
	st.restartClocks(now)
	st.Status, st.DueAt, st.Waits, st.Wake = RunQueued, now, nil, false
	st.Held, st.NeedsKey = false, nil
	st.Output, st.Err, st.Anchor, st.Ended, st.ChangedBy = nil, nil, "", time.Time{}, ""
	st.BodyTries, st.BodySnoozes, st.BodyReclaims, st.BodyDefinite, st.BodyStarted = 0, 0, 0, false, time.Time{}
	st.BodyKeyed, st.BodyUnsure, st.BodyNew, st.BodyCut, st.Refused = false, false, false, false, false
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
