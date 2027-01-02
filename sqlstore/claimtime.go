package sqlstore

import (
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// When a claim may take a run is the claim_at column. The whole rule is
// claimTimes, which the save of a run applies. A statement that changes many
// runs without loading them writes claim_at with one of the SQL forms at the end
// of this file; each says which part of the rule it leaves out, and why it may.
//
// A new condition goes into claimTimes and into every form. TestClaimTimeFormsAgree
// compares each form with what a save writes.

// rowTimes are the wake_at, claim_at and dead_at columns; nil is NULL.
type rowTimes struct{ wake, claim, dead any }

// claimTimes says when a claim may take the run, or end it.
func claimTimes(st *journal.RunState, m *rowMeta) rowTimes {
	at := rowTimes{wake: wakeAt(st, m), dead: deadAt(st, m)}
	if m.deadAt, _ = at.dead.(int64); m.deadAt == heldDown {
		at.wake = nil // no waiter of a key either: a free slot is for one that can take it
	}
	held := st.Operator && m.leaseUntil != 0 // due when that lease ends, whatever its key says
	switch {
	case m.paused:
	case at.dead != nil: // a claim ends it (endDead), and hands it to nobody
	case m.blocked != "" && !held:
		at.claim = rechecked(at.wake, m.recheck) // until it is offered a slot (wakeBlocked)
	default:
		at.claim = at.wake
	}
	return at
}

// dueAt is the run's own due time for the due_at column, NULL when none.
func dueAt(st *journal.RunState) any {
	if st.DueAt.IsZero() {
		return nil
	}
	return nanos(st.DueAt)
}

// deadAt is when a claim may end the run: a running run asked to cancel, once its
// lease is over, and not before the time a claim that works on it set (endDead).
// A run held down for the end of one above it keeps heldDown. It is nil for any
// other run.
func deadAt(st *journal.RunState, m *rowMeta) any {
	switch {
	case st.Status.Ended():
		return nil
	case m.deadAt == heldDown:
		return int64(heldDown)
	case st.Status != journal.RunRunning || !st.CancelAsked || m.leaseUntil == 0:
		return nil
	}
	return max(m.leaseUntil, m.deadAt)
}

// wakeAt is when the run's state makes it claimable: a queued run's due
// time (an operator's lease end while one holds it), a waiting run's
// deadline, a running run's lease end; nil when none of them makes it due.
func wakeAt(st *journal.RunState, m *rowMeta) any {
	switch {
	case st.Operator && st.Status == journal.RunQueued:
		// A queued run an operator holds is claimable at the later of
		// the lease's end and its own due time: before its due time a
		// claim's Begin refuses it, so an earlier claim time would only
		// make a candidate no claim can take.
		if d := nanos(st.DueAt); !st.DueAt.IsZero() && d > m.leaseUntil {
			return d
		}
		return m.leaseUntil
	case st.Status == journal.RunQueued:
		return nanos(st.DueAt)
	case st.Status == journal.RunWaiting:
		if st.DueAt.IsZero() {
			return nil
		}
		// An operator's lease holds the run like a worker's: a deadline that
		// passes under it waits for the lease to end.
		if d := nanos(st.DueAt); !st.Operator || m.leaseUntil <= d {
			return d
		}
		return m.leaseUntil
	case st.Status == journal.RunRunning:
		if m.leaseUntil > 0 {
			return m.leaseUntil
		}
	}
	return nil
}

// rechecked is the claim time of a run that waits for a full key and has no offer: its
// recheck time, or never (nil) when it has none. One whose recheck time came before it was due
// (its timeout ended while it slept) gets the moment before its wake time, and not that itself:
// claim_at = wake_at is what says that a waiter was offered a slot (isOffered). It was due when
// it began to wait, so that moment is over.
func rechecked(wake any, recheck int64) any {
	w, ok := wake.(int64)
	if !ok || recheck == 0 {
		return nil
	}
	if recheck <= w {
		return w - 1
	}
	return recheck
}

// isOffered reports whether a claim that finds a queued waiter takes it for a slot it was
// offered. One that no time lets ask again counts as offered too. It may have been due since
// the operator who held it died: then one offer too few is out until its admission.
func isOffered(st *journal.RunState, m *rowMeta) bool {
	return m.blocked != "" && (m.recheck == 0 || m.claimAt == nanos(st.DueAt))
}

// recheckedSQL is rechecked in SQL: the claim_at of a run that waits for a full
// key and is not paused. It leaves out every other condition.
const recheckedSQL = `CASE
	WHEN recheck_at IS NULL OR wake_at IS NULL THEN NULL
	WHEN recheck_at > wake_at THEN recheck_at
	ELSE wake_at - 1
END`

// recheckedAtSQL is recheckedSQL for a due run that starts to wait for a key in the
// same statement, which gives it the recheck_at of the SQL again (askAgain). It leaves
// out the rest: only a run that is due is set aside (setAside).
func recheckedAtSQL(again string) string {
	return "CASE WHEN wake_at >= " + again + " THEN wake_at - 1 ELSE " + again + " END"
}

// sqlArgs is an SQL expression with its arguments.
type sqlArgs struct {
	sql  string
	args []any
}

// askAgain is Admission.AskAgainAt in SQL: the recheck_at of each row that a statement
// over the runs table writes, from the row's own timeout_from. NULL for never.
func askAgain(a backend.Admission) sqlArgs {
	const (
		given = "CAST(? AS BIGINT)"
		ends  = "timeout_from + CAST(? AS BIGINT)"
	)
	timeout, at := int64(min(a.Timeout, longestTimeout)), nanos(a.RecheckAt)
	switch {
	case a.Timeout <= 0 && a.RecheckAt.IsZero():
		return sqlArgs{"CAST(NULL AS BIGINT)", nil}
	case a.Timeout <= 0:
		return sqlArgs{given, []any{at}}
	case a.RecheckAt.IsZero():
		return sqlArgs{ends, []any{timeout}}
	}
	return sqlArgs{"CASE WHEN " + ends + " < " + given + " THEN " + ends + " ELSE " + given + " END", []any{timeout, at, timeout, at}}
}

// longestTimeout bounds what askAgain adds to a time: a column of nanoseconds ends in
// the year 2262, and a sum past it is an error in Postgres.
const longestTimeout = 100 * 365 * 24 * time.Hour

// claimAfterPauseSQL is the claim_at of a live run whose paused column the same
// statement writes (SetPaused), from the pauses that cover it now. A run that is
// leased is due when its lease ends, whatever its key says. It does not look
// whether the key a run waits for has a free slot: the save offers those, under each
// key's lock.
const claimAfterPauseSQL = `CASE
	WHEN ` + pauseCovers + ` OR dead_at IS NOT NULL THEN NULL
	WHEN blocked IS NULL OR lease_until > 0 THEN wake_at
	ELSE ` + recheckedSQL + `
END`

// claimWhileRunningSQL is the claim_at of a running run whose lease is renewed: the
// new end of the lease, its argument. It leaves out the due time and the recheck
// time, which a running run does not have.
const claimWhileRunningSQL = `CASE
	WHEN paused = 0 AND cancel_asked = 0 AND ` + notFullSQL + ` THEN CAST(? AS BIGINT)
END`

// claimSQL is the claim_at of a waiter that is offered a slot: its wake_at, or the
// rechecked time while the key is full for it, holders outside the engine counted.
// It leaves out the lease of an operator: a waiter with a lease is offered none.
const claimSQL = `CASE
	WHEN paused = 1 OR dead_at IS NOT NULL THEN NULL
	WHEN ` + notFullSQL + ` THEN wake_at
	ELSE ` + recheckedSQL + `
END`

// notFullSQL is the condition that a run does not wait for a full key, in a
// statement over the runs table.
const notFullSQL = `(blocked IS NULL OR NOT EXISTS (
	SELECT 1 FROM {limits} l
	WHERE l.key_hash = blocked AND l.no_limit = 0 AND l.held + outside >= l.max_runs
))`

// passWake ends the offer a claim took the run for: when the transaction saves, the
// next waiter gets it, if a slot is still free.
func (x *sqlTx) passWake(m *rowMeta) {
	if m.woken != "" {
		x.limits.freed(m.woken)
		m.woken = ""
	}
}
