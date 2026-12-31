package sqlstore

import (
	"context"
	"database/sql"
	"sort"

	"github.com/ubgo/workflow/engine/backend"
)

// SetPaused implements backend.Pauser: the pause row and the paused column
// of every run it covers, in one write. A target that names both a queue
// and a flow is kept and covers no run, as in the memory backend.
func (b *Backend) SetPaused(ctx context.Context, t backend.PauseTarget, paused bool) error {
	return b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		s := x.s
		if err := x.pauseLock(false); err != nil {
			return err
		}
		if _, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(tblPauses)+" WHERE queue = ? AND flow = ?"), t.Queue, t.Flow); err != nil {
			return err
		}
		if paused {
			now, err := x.now()
			if err != nil {
				return err
			}
			_, err = x.tx.ExecContext(x.ctx, s.sql("INSERT INTO "+s.name(tblPauses)+" (queue, flow, at) VALUES (?, ?, ?)"), t.Queue, t.Flow, nanos(now))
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
		r := s.name(tblRuns)
		q := "UPDATE " + r + " SET paused = CASE WHEN " + s.pauseCovers(r) + " THEN 1 ELSE 0 END WHERE " + cover
		if _, err := x.tx.ExecContext(x.ctx, s.sql(q), arg); err != nil {
			return err
		}
		q = "UPDATE " + r + " SET claim_at = CASE WHEN paused = 1 OR dead_at IS NOT NULL THEN NULL WHEN blocked IS NULL OR lease_until > 0 THEN wake_at ELSE " + recheckedSQL + " END WHERE " + cover
		res, err := x.tx.ExecContext(x.ctx, s.sql(q), arg)
		if err != nil {
			return err
		}
		if !paused {
			// The save offers the free slots of each key to its first waiters,
			// under the key's lock.
			keys, err := x.strings("SELECT DISTINCT blocked FROM "+r+" WHERE "+cover+" AND blocked IS NOT NULL", arg)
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
			if n, err := res.RowsAffected(); err != nil || n > 0 {
				x.due = true
			}
		}
		return nil
	})
}

// Paused implements backend.Pauser.
func (b *Backend) Paused(ctx context.Context) ([]backend.PauseTarget, error) {
	s := b.s
	var out []backend.PauseTarget
	err := s.query(ctx, "SELECT queue, flow FROM "+s.name(tblPauses), nil, func(rows *sql.Rows) error {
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
	sort.Slice(out, func(i, j int) bool { return out[i].Flow+"\x00"+out[i].Queue < out[j].Flow+"\x00"+out[j].Queue })
	return out, nil
}

// pauseCovers is the condition "a pause row covers the run row r": a
// flow's pause (queue "") or a queue's (flow "").
func (s *Store) pauseCovers(r string) string {
	return "EXISTS (SELECT 1 FROM " + s.name(tblPauses) + " p WHERE (p.queue = '' AND p.flow = " + r + ".flow) OR (p.flow = '' AND p.queue = " + r + ".queue))"
}

// pauseLock takes the store's pause lock until the transaction ends, on
// Postgres: shared by the writes that read the pauses for a new run,
// exclusive for a write that changes them. Under read committed an UPDATE
// does not see a row another transaction inserts after it began, so without
// it a run created while a pause changed kept the old pause state for good.
func (x *sqlTx) pauseLock(shared bool) error {
	if !x.s.pg() || shared && x.pausesHeld {
		return nil
	}
	fn := "pg_advisory_xact_lock"
	if shared {
		fn += "_shared"
	}
	_, err := x.tx.ExecContext(x.ctx, "SELECT "+fn+"(hashtext($1))", x.s.name(tblPauses))
	x.pausesHeld = x.pausesHeld || shared && err == nil
	return err
}

// pausedFor reports whether a pause covers a new run of the flow and queue.
// On Postgres it first takes the pause lock shared, so a SetPaused never
// runs between this read and the commit that writes the run: it waits, and
// its UPDATE then sees the run (SQLite serialises every write anyway).
func (x *sqlTx) pausedFor(flow, queue string) (bool, error) {
	s := x.s
	if err := x.pauseLock(true); err != nil {
		return false, err
	}
	var n int
	q := s.sql("SELECT COUNT(*) FROM " + s.name(tblPauses) + " WHERE (queue = '' AND flow = ?) OR (flow = '' AND queue = ?)")
	err := x.tx.QueryRowContext(x.ctx, q, flow, queue).Scan(&n)
	return n > 0, err
}
