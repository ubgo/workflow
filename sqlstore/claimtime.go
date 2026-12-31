package sqlstore

import (
	"github.com/ubgo/workflow/journal"
)

// When a claim may take a run is the claim_at column. The whole rule is
// claimTimes, which the save of a run applies. A statement that changes many
// runs without loading them writes claim_at with one of the SQL forms at the end
// of this file; each says which part of the rule it leaves out, and why it may.
// A new condition goes into claimTimes and into every form.

// rowTimes are the wake_at, claim_at and dead_at columns; nil is NULL.
type rowTimes struct{ wake, claim, dead any }

// claimTimes says when a claim may take the run, or end it.
func claimTimes(st *journal.RunState, m *rowMeta) rowTimes {
	at := rowTimes{wake: wakeAt(st, m), dead: deadAt(st, m)}
	if m.deadAt, _ = at.dead.(int64); m.deadAt == heldDown {
		at.wake = nil // nor is it among the waiters of a key: a freed slot is for one that can take it
	}
	switch {
	case m.paused || at.dead != nil: // endDead ends the second, no claim hands it out
	case m.blocked != "" && (!st.Operator || m.leaseUntil == 0): // one an operator holds is due when that lease ends, whatever its key says
		at.claim = rechecked(at.wake, m.recheck) // until the save offers it a slot (wakeBlocked)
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

// deadAt is when a claim may end the run: a running run asked to cancel, once
// its worker is dead for certain, and not before the time a claim that works on
// it set (endDead). A run held down for the end of one above it keeps heldDown.
// It is nil for any other run.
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
		// An operator's lease holds the run like a worker's (6.2,
		// AcquireForOperator): a deadline that passes under it waits for
		// the lease to end.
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

// rechecked is the claim time of a run waiting for a full key: its wake
// time, but not before recheck, or never (nil) when it has no recheck time.
func rechecked(wake any, recheck int64) any {
	w, ok := wake.(int64)
	if !ok || recheck == 0 {
		return nil
	}
	return max(w, recheck)
}

// recheckedSQL is rechecked in SQL: the claim_at of a run that waits for a full
// key and is not paused. It leaves out every other condition.
const recheckedSQL = "CASE WHEN recheck_at IS NULL OR wake_at IS NULL THEN NULL WHEN recheck_at > wake_at THEN recheck_at ELSE wake_at END"

// recheckedAtSQL is recheckedSQL for a due run that starts to wait for a key
// in the same statement, whose new recheck_at is a parameter: it takes the
// value twice.
const recheckedAtSQL = "CASE WHEN wake_at > ? THEN wake_at ELSE CAST(? AS BIGINT) END"

// claimAfterPauseSQL is the claim_at of a live run whose paused column was just
// written. It does not look whether the key a run waits for has a free slot: the
// save offers the free slots of those keys, under each key's lock. A run
// that is leased is due when its lease ends, whatever its key says.
const claimAfterPauseSQL = "CASE WHEN paused = 1 OR dead_at IS NOT NULL THEN NULL WHEN blocked IS NULL OR lease_until > 0 THEN wake_at ELSE " + recheckedSQL + " END"

// claimWhileRunningSQL is the claim_at of a running run whose lease is renewed:
// the new end of the lease, its parameter. It leaves out the due time and the
// recheck time, which a running run does not have.
func (s *Store) claimWhileRunningSQL() string {
	return "CASE WHEN paused = 0 AND cancel_asked = 0 AND " + s.notFull() + " THEN CAST(? AS BIGINT) END"
}

// claimSQL is the claim_at of a run row from its columns: wake_at while
// nothing holds it back, the rechecked time while it waits for a full key,
// NULL while it is paused, and for a run that endDead ends. It leaves out the
// lease of an operator: it is written only for waiters without a lease.
func (s *Store) claimSQL() string {
	return "CASE WHEN paused = 1 OR dead_at IS NOT NULL THEN NULL WHEN " + s.notFull() + " THEN wake_at ELSE " + recheckedSQL + " END"
}

// notFull is the SQL condition that a run is not waiting for a full key,
// for statements over the runs table.
func (s *Store) notFull() string {
	return "(blocked IS NULL OR NOT EXISTS (SELECT 1 FROM {limits} l WHERE l.key_hash = blocked AND l.no_limit = 0 AND l.held + outside >= l.max_runs))"
}

// passWake answers the wake a claimed run took from its key's waiters: the
// next ones are woken when the transaction saves, if a slot is still free.
func (x *sqlTx) passWake(m *rowMeta) {
	if m.woken != "" {
		x.freed(m.woken)
		m.woken = ""
	}
}
