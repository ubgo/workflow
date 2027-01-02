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

// pauseChunk bounds the runs one transaction of SetPaused marks, and waitChunk those that
// wait for a limit: each of these can bring the key of another limit, whose row the
// transaction holds until it ends.
const (
	pauseChunk = 500
	waitChunk  = 100
)

// SetPaused implements backend.Pauser. It writes the row of the pause and commits it.
// From then on no claim takes a run of the target, and what is started reads
// the pause itself. Then it marks the live runs there are, a part to a transaction, and
// holds no run while it waits for another: a running one can renew its lease meanwhile.
//
// An unpause that ends in the middle must not be lost: its row stays until every run is
// marked, with a time below 0. Such a pause covers nothing, and Paused still lists it.
//
// A target that names both a queue and a flow is kept, and covers no run.
func (b *Backend) SetPaused(ctx context.Context, t backend.PauseTarget, paused bool) error {
	var ending int64 // the time in the row of a pause that ends
	err := b.s.inTx(ctx, func(x *sqlTx) error {
		if err := x.lockPauses(t); err != nil {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		if !paused {
			ending = -max(nanos(now), 1)
			_, err := x.exec("UPDATE {pauses} SET at = ? WHERE queue = ? AND flow = ?", ending, t.Queue, t.Flow)
			return err
		}
		if _, err := x.exec("DELETE FROM {pauses} WHERE queue = ? AND flow = ?", t.Queue, t.Flow); err != nil {
			return err
		}
		_, err = x.exec("INSERT INTO {pauses} (queue, flow, at) VALUES (?, ?, ?)", t.Queue, t.Flow, max(nanos(now), 0))
		return err
	})
	if err != nil {
		return err
	}
	if t.Queue == "" || t.Flow == "" {
		if err := b.markCovered(ctx, t, paused); err != nil {
			return err
		}
	}
	if paused {
		return nil
	}
	return b.s.inTx(ctx, func(x *sqlTx) error { // not the row of a pause that came after
		_, err := x.exec("DELETE FROM {pauses} WHERE queue = ? AND flow = ? AND at = ?", t.Queue, t.Flow, ending)
		return err
	})
}

// markCovered writes the paused column of the live runs of t, from the pauses there are
// when it comes to each run. Only live runs are written, so a pause does not cost the
// history of the flow: no claim takes a stopped run, and one that is resumed or reset
// reads the pauses when it is saved, as a new one does. So the ids are read once.
func (b *Backend) markCovered(ctx context.Context, t backend.PauseTarget, paused bool) error {
	cover, arg := "queue = ?", t.Queue
	if t.Flow != "" {
		cover, arg = "flow = ?", t.Flow
	}
	var free, waiting []string
	q := "SELECT id, CASE WHEN blocked IS NULL THEN 0 ELSE 1 END FROM {runs} WHERE " + cover + " AND status IN " + liveStatuses
	err := b.s.query(ctx, q, []any{arg}, func(rows *sql.Rows) error {
		var (
			id    string
			waits int
		)
		if err := rows.Scan(&id, &waits); err != nil {
			return err
		}
		if waits == 1 && !paused {
			waiting = append(waiting, id)
		} else {
			free = append(free, id)
		}
		return nil
	})
	if err != nil {
		return err
	}
	// An unpause offers the free slots of a limit to the runs that wait for it, and waits
	// for the row of the limit. It holds no running run then: none waits for a limit.
	cond := " AND blocked IS NULL"
	if paused {
		cond = ""
	}
	var left []string // held by another write, or changed since they were read
	for _, c := range []struct {
		ids  []string
		cond string
		n    int
	}{{free, cond, pauseChunk}, {waiting, " AND blocked IS NOT NULL", waitChunk}} {
		for part := range slices.Chunk(c.ids, c.n) {
			got, err := b.markPaused(ctx, part, c.cond+b.s.skipLocked(), paused)
			if err != nil {
				return err
			}
			left = append(left, without(part, got)...)
		}
	}
	for part := range slices.Chunk(left, lockChunk) {
		var live []string
		q := "SELECT id FROM {runs} WHERE id IN (" + marks(len(part)) + ") AND status IN " + liveStatuses
		err := b.s.query(ctx, q, stringArgs(part), func(rows *sql.Rows) error {
			var id string
			err := rows.Scan(&id)
			live = append(live, id)
			return err
		})
		if err != nil {
			return err
		}
		for _, id := range live { // each waits for its row, and holds no other
			if _, err := b.markPaused(ctx, []string{id}, b.s.forUpdate(), paused); err != nil {
				return err
			}
		}
	}
	return nil
}

// markPaused writes the paused column of the live ones among ids in a transaction of its
// own, and answers the runs it locked for that. which ends the statement that locks them.
func (b *Backend) markPaused(ctx context.Context, ids []string, which string, paused bool) (got []string, err error) {
	err = b.s.inTx(ctx, func(x *sqlTx) (err error) {
		got, err = x.strings("SELECT id FROM {runs} WHERE id IN ("+marks(len(ids))+") AND status IN "+liveStatuses+which, stringArgs(ids)...)
		if err != nil || len(got) == 0 {
			return err
		}
		// A statement of its own: it sees every pause committed before the rows were locked.
		in, args := " WHERE id IN ("+marks(len(got))+")", stringArgs(got)
		const now = "CASE WHEN " + pauseCovers + " THEN 1 ELSE 0 END"
		wrote, err := x.exec("UPDATE {runs} SET paused = "+now+", claim_at = "+claimAfterPauseSQL+in+" AND paused <> "+now, args...)
		if err != nil || wrote == 0 || paused {
			return err
		}
		x.due = true // work may be due now: wake the listeners
		keys, err := x.strings("SELECT DISTINCT blocked FROM {runs}"+in+" AND blocked IS NOT NULL", args...)
		for _, k := range keys {
			x.limits.changed(k) // the save offers its free slots, under the key's lock
		}
		return err
	})
	return got, err
}

// without is the ids that are not in got.
func without(ids, got []string) []string {
	in := make(map[string]bool, len(got))
	for _, id := range got {
		in[id] = true
	}
	return slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return in[id] })
}

// Paused implements backend.Pauser: every pause, by flow and queue, also one whose end
// was cut off (SetPaused).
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
			WHERE p.at >= 0 AND ((p.queue = '' AND p.flow = {runs}.flow) OR (p.flow = '' AND p.queue = {runs}.queue)))`

// pausesOf is the condition for the pauses that cover a run not written yet. Its
// arguments are the run's flow and its queue.
const pausesOf = "at >= 0 AND ((queue = '' AND flow = ?) OR (flow = '' AND queue = ?))"

// pausesNow reads the queues and the flows that are paused now.
func (x *sqlTx) pausesNow() (queues, flows map[string]bool, err error) {
	queues, flows = map[string]bool{}, map[string]bool{}
	ps, err := queryAll(x, scanTwo, "SELECT queue, flow FROM {pauses} WHERE at >= 0 AND (queue = '' OR flow = '')")
	for _, p := range ps {
		if p[1] != "" {
			flows[p[1]] = true
		} else {
			queues[p[0]] = true
		}
	}
	return queues, flows, err
}

// The pause locks, on Postgres. An UPDATE there does not see a row that another
// transaction inserts after it began: without a lock a run started while a pause
// changed would keep the old pause state for good. So a write that makes a run, or
// makes a stopped one live again, holds the lock of the run's flow and that of its
// queue shared until it ends, and SetPaused holds the lock of its target alone. Then
// a pause waits for the starts it covers, and only those wait for it. It has let the locks go
// when it marks the runs.
//
// The locks come before every row in the lock order (lockorder.go), the flows first.

// flowPause and queuePause name the pause lock of a flow and of a queue.
func flowPause(flow string) string   { return "flow:" + flow }
func queuePause(queue string) string { return "queue:" + queue }

// lockPauses takes the lock for a change of the pause of t. Two changes that cover the
// same run need no order between them: each marks it after its own row is there, one
// after the other, and the later one sees both rows.
func (x *sqlTx) lockPauses(t backend.PauseTarget) error {
	if !x.s.pg() {
		return nil
	}
	target := queuePause(t.Queue)
	if t.Flow != "" {
		target = flowPause(t.Flow)
	}
	_, err := x.exec("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", x.pauseLock(target))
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

// tryPausesShared is lockPausesShared without a wait: a relockError names the locks when
// another transaction has one of them, or waits for it.
func (x *sqlTx) tryPausesShared(targets ...string) error {
	if !x.s.pg() || x.readOnly {
		return nil
	}
	for _, t := range targets {
		if x.pausesHeld[t] {
			continue
		}
		var got bool
		if err := x.queryRow("SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1, 0))", x.pauseLock(t)).Scan(&got); err != nil {
			return err
		}
		if !got {
			return &relockError{pauses: targets}
		}
		x.holdPauses(t)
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
// again, before it locks a row. Another write may move the run to another queue, and a run
// above it may go on with it: the save then asks for the locks of those (pausedFor).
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
//
// The transaction may hold rows by now, so it does not wait for a lock that it cannot have
// at once: it runs again and takes that one first (relockError). Only the app's own
// transaction, which cannot run again, waits.
func (x *sqlTx) pausedFor(flow, queue string) (bool, error) {
	targets := []string{flowPause(flow), queuePause(queue)}
	if x.oneTry {
		if err := x.lockPausesShared(targets...); err != nil {
			return false, err
		}
	} else if err := x.tryPausesShared(targets...); err != nil {
		return false, err
	}
	var n int
	err := x.queryRow("SELECT COUNT(*) FROM {pauses} WHERE "+pausesOf, flow, queue).Scan(&n)
	return n > 0, err
}
