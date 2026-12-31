package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// SetPaused implements backend.Pauser: it writes the pause and marks every live
// run it covers, in one transaction. A target that names both a queue and a flow
// is kept, and covers no run.
func (b *Backend) SetPaused(ctx context.Context, t backend.PauseTarget, paused bool) error {
	return b.s.inTx(ctx, func(x *sqlTx) error {
		if err := x.lockPauses(t); err != nil {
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
		// Only live runs are written, so a pause does not cost the history of the
		// flow. No claim takes a stopped run, and one that is resumed or reset
		// reads the pauses again when it is saved.
		cover += " AND status IN " + liveStatuses
		if x.s.pg() {
			var n int64
			if err := x.queryRow(lockCoveredSQL(cover), arg, arg).Scan(&n); err != nil {
				return err
			}
		}
		wrote, err := x.exec("UPDATE {runs} SET paused = CASE WHEN "+pauseCovers+" THEN 1 ELSE 0 END, claim_at = "+claimAfterPauseSQL+" WHERE "+cover, arg)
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
				x.limits.changed(k)
			}
			x.due = x.due || wrote > 0 // work may be due now: wake the listeners
		}
		return nil
	})
}

// lockCoveredSQL locks the runs a change of a pause is about to write in the lock order
// (lockorder.go), the deepest of a tree first and by id within a depth. An UPDATE alone
// takes them in the order of an index, and could meet a write to a tree in a circle. It
// counts how many runs are above each by probing one parent after the other: a join
// could read the whole table. A run without a parent costs no probe. cover is there
// twice, with its argument.
func lockCoveredSQL(cover string) string {
	return `WITH RECURSIVE up(id, above, depth) AS (
		SELECT id, parent, 0 FROM {runs} WHERE ` + cover + `
		UNION ALL
		SELECT id, (SELECT p.parent FROM {runs} p WHERE p.id = up.above), depth + 1
		FROM up
		WHERE above IS NOT NULL
	), depths(run, depth) AS (SELECT id, MAX(depth) FROM up GROUP BY id)
	SELECT COUNT(*) FROM (
		SELECT r.id
		FROM {runs} r
		JOIN depths d ON d.run = r.id
		WHERE ` + cover + `
		ORDER BY d.depth DESC, r.id
		FOR UPDATE OF r
	) locked`
}

// Paused implements backend.Pauser: every pause, by flow and queue.
func (b *Backend) Paused(ctx context.Context) ([]backend.PauseTarget, error) {
	var out []backend.PauseTarget
	err := b.s.query(ctx, "SELECT queue, flow FROM {pauses}", nil, func(rows *sql.Rows) error {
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

// The pause locks, on Postgres. An UPDATE there does not see a row that another
// transaction inserts after it began: without a lock a run started while a pause
// changed would keep the old pause state for good. So a write that makes a run, or
// makes a stopped one live again, holds the lock of the run's flow and that of its
// queue shared until it ends, and SetPaused holds the lock of its target alone. Then
// a pause waits for the starts it covers, and only those wait for it.
//
// The locks come before every row in the lock order (lockorder.go), the flows first.

// flowPause and queuePause name the pause lock of a flow and of a queue.
func flowPause(flow string) string   { return "flow:" + flow }
func queuePause(queue string) string { return "queue:" + queue }

// lockPauses takes the locks for a change of the pause of t. The second is one for the
// store: two pauses that cover the same run write its row one after the other, the
// later one with both pauses in sight. It comes last, so a pause that waits for a start
// holds up no pause of another target.
func (x *sqlTx) lockPauses(t backend.PauseTarget) error {
	if !x.s.pg() {
		return nil
	}
	const lock = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
	target := queuePause(t.Queue)
	if t.Flow != "" {
		target = flowPause(t.Flow)
	}
	if _, err := x.exec(lock, x.pauseLock(target)); err != nil {
		return err
	}
	_, err := x.exec(lock, x.s.name(tblPauses))
	return err
}

// pauseLock is the whole name of a pause lock: another store of the database has others.
func (x *sqlTx) pauseLock(target string) string { return x.s.name(tblPauses) + " " + target }

// sharedPausesSQL takes n pause locks shared, in the order of its arguments.
func sharedPausesSQL(n int) string {
	return "SELECT COUNT(pg_advisory_xact_lock_shared(hashtextextended(l.name, 0))) FROM (VALUES " +
		strings.TrimSuffix(strings.Repeat("(CAST(? AS TEXT)), ", n), ", ") + ") l(name)"
}

// lockPausesShared takes the pause locks of targets that the transaction does not hold.
func (x *sqlTx) lockPausesShared(targets ...string) error {
	if !x.s.pg() || x.readOnly {
		return nil
	}
	slices.Sort(targets) // the flows are before the queues
	targets = slices.DeleteFunc(slices.Compact(targets), func(t string) bool { return x.pausesHeld[t] })
	for part := range slices.Chunk(targets, lockChunk) {
		names := make([]any, len(part))
		for i, t := range part {
			names[i] = x.pauseLock(t)
		}
		var n int
		if err := x.queryRow(sharedPausesSQL(len(part)), names...).Scan(&n); err != nil {
			return err
		}
		x.holdPauses(part...)
	}
	return nil
}

// holdPauses notes that the transaction has the pause locks of targets.
func (x *sqlTx) holdPauses(targets ...string) {
	if x.pausesHeld == nil {
		x.pausesHeld = map[string]bool{}
	}
	for _, t := range targets {
		x.pausesHeld[t] = true
	}
}

// lockPausesOf takes the pause locks for a write that may make a stopped run live
// again, before it locks a row. Another write may move the run to another queue: its
// save then asks for the lock of that one (pausedFor).
func (x *sqlTx) lockPausesOf(id journal.RunID) error {
	if !x.s.pg() || x.readOnly {
		return nil
	}
	var flow, queue string
	err := x.queryRow("SELECT flow, queue FROM {runs} WHERE id = ?", string(id)).Scan(&flow, &queue)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return x.lockPausesShared(flowPause(flow), queuePause(queue))
}

// pausedFor reports whether a pause covers a run of the flow and queue that this
// transaction is about to write. It holds their pause locks from then on: a SetPaused
// waits until the run is committed, and then its UPDATE sees it.
func (x *sqlTx) pausedFor(flow, queue string) (bool, error) {
	if err := x.lockPausesShared(flowPause(flow), queuePause(queue)); err != nil {
		return false, err
	}
	var n int
	err := x.queryRow("SELECT COUNT(*) FROM {pauses} WHERE "+pausesOf, flow, queue).Scan(&n)
	return n > 0, err
}
