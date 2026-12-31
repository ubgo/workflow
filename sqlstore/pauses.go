package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"slices"
	"strings"

	"github.com/ubgo/workflow/engine/backend"
)

// SetPaused implements backend.Pauser: the pause row and the paused column
// of every run it covers, in one write. A target that names both a queue
// and a flow is kept and covers no run, as in the memory backend.
func (b *Backend) SetPaused(ctx context.Context, t backend.PauseTarget, paused bool) error {
	return b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		if err := x.lockPauses(); err != nil {
			return err
		}
		if _, err := x.exec("DELETE FROM {pauses} WHERE queue = ? AND flow = ?", t.Queue, t.Flow); err != nil {
			return err
		}
		if paused {
			now, err := x.now()
			if err != nil {
				return err
			}
			_, err = x.exec("INSERT INTO {pauses} (queue, flow, at) VALUES (?, ?, ?)", t.Queue, t.Flow, nanos(now))
			if err != nil {
				return err
			}
		}
		var (
			cover string
			arg   string
		)
		switch {
		case t.Flow != "" && t.Queue == "":
			cover, arg = "flow = ?", t.Flow
		case t.Flow == "":
			cover, arg = "queue = ?", t.Queue
		default:
			return nil
		}
		// Only live runs are written: a stopped run is never claimed, and one
		// that a resume or reset makes live again reads its pause afresh
		// (save), so a pause costs the live runs it covers, not the history
		// of the queue or flow (6.9).
		cover += " AND status IN " + liveStatuses
		q := "UPDATE {runs} SET paused = CASE WHEN " + pauseCovers + " THEN 1 ELSE 0 END WHERE " + cover
		if _, err := x.exec(q, arg); err != nil {
			return err
		}
		wrote, err := x.exec("UPDATE {runs} SET claim_at = "+claimAfterPauseSQL+" WHERE "+cover, arg)
		if err != nil {
			return err
		}
		if !paused {
			// The save offers the free slots of each key to its first waiters,
			// under the key's lock.
			keys, err := x.strings("SELECT DISTINCT blocked FROM {runs} WHERE "+cover+" AND blocked IS NOT NULL", arg)
			if err != nil {
				return err
			}
			for _, k := range keys {
				x.wake[k] = true
			}
		}
		if !paused {
			// An unpause can make covered runs claimable now: wake the
			// listeners, as any other write that makes work due does.
			x.due = x.due || wrote > 0
		}
		return nil
	})
}

// Paused implements backend.Pauser.
func (b *Backend) Paused(ctx context.Context) ([]backend.PauseTarget, error) {
	s := b.s
	var out []backend.PauseTarget
	err := s.query(ctx, "SELECT queue, flow FROM {pauses}", nil, func(rows *sql.Rows) error {
		var t backend.PauseTarget
		if err := rows.Scan(&t.Queue, &t.Flow); err != nil {
			return err
		}
		out = append(out, t)
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b backend.PauseTarget) int {
		return cmp.Or(strings.Compare(a.Flow, b.Flow), strings.Compare(a.Queue, b.Queue))
	})
	return out, nil
}

// pauseCovers is the condition that a pause covers a row of the runs table: its
// flow's (queue "") or its queue's (flow "").
const pauseCovers = `EXISTS (
			SELECT 1
			FROM {pauses} p
			WHERE (p.queue = '' AND p.flow = {runs}.flow) OR (p.flow = '' AND p.queue = {runs}.queue))`

// pausesOf is the condition for the pauses that cover a run not written yet. Its
// arguments are the run's flow and its queue.
const pausesOf = "(queue = '' AND flow = ?) OR (flow = '' AND queue = ?)"

// lockPauses takes the store's pause lock until the transaction ends, for a
// write that changes the pauses. On Postgres an UPDATE does not see a row another
// transaction inserts after it began: without the lock a run created while a
// pause changed would keep the old pause state for good.
func (x *sqlTx) lockPauses() error {
	if !x.s.pg() {
		return nil
	}
	_, err := x.exec("SELECT pg_advisory_xact_lock(hashtext($1))", x.s.name(tblPauses))
	return err
}

// lockPausesShared is lockPauses for a write that reads the pauses for a new
// run: such writes do not wait for each other.
func (x *sqlTx) lockPausesShared() error {
	if !x.s.pg() || x.pausesHeld {
		return nil
	}
	_, err := x.exec("SELECT pg_advisory_xact_lock_shared(hashtext($1))", x.s.name(tblPauses))
	x.pausesHeld = err == nil
	return err
}

// pausedFor reports whether a pause covers a new run of the flow and queue.
// On Postgres it first takes the pause lock shared, so a SetPaused never
// runs between this read and the commit that writes the run: it waits, and
// its UPDATE then sees the run (SQLite serialises every write anyway).
func (x *sqlTx) pausedFor(flow, queue string) (bool, error) {
	if err := x.lockPausesShared(); err != nil {
		return false, err
	}
	var n int
	err := x.queryRow("SELECT COUNT(*) FROM {pauses} WHERE "+pausesOf, flow, queue).Scan(&n)
	return n > 0, err
}
