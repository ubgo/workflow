package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Move implements backend.Mover.
func (b *Backend) Move(ctx context.Context, id workflow.RunID, version int) error {
	return b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error { return x.move(id, version) })
}

func (x *sqlTx) move(id workflow.RunID, version int) error {
	st, err := x.Run(id)
	switch {
	case err != nil:
		return err
	case st == nil:
		return notFound(id)
	case st.Status.Ended():
		return fmt.Errorf("%w: run %s", journal.ErrRunEnded, id)
	}
	st.Pin = version
	m := x.rows[id]
	m.stale = m.named // the body of the new version may name other keys, or none
	m.unblock()
	x.passWake(m) // of a dead worker: a slot was offered to the version the run leaves
	return nil
}

// unended are the first n runs of a pin that did not end, by id, after one.
// Each status is one range of an index read in its order. Asked for all at once,
// or with status = ?, the order is the id's alone, and Postgres may walk the
// primary key for it, past every run of other flows. All are one statement, so a
// run that goes from one status to another is in one of them.
func (x *sqlTx) unended(flow string, pin int, cond, after string, n int) ([]string, error) {
	var parts []string
	var args []any
	for i, st := range unended {
		parts = append(parts, "SELECT id FROM (SELECT id FROM "+x.s.name(tblRuns)+" WHERE status >= ? AND status <= ? AND flow = ? AND pin = ? AND pruned = 0"+cond+" AND id > ? ORDER BY status, flow, pin, id LIMIT ?) s"+strconv.Itoa(i))
		args = append(args, st, st, flow, pin, after, n)
	}
	return x.strings(strings.Join(parts, " UNION ALL ")+" ORDER BY id LIMIT ?", append(args, n)...)
}

// MoveMatching implements backend.BulkMover: up to n runs, by id, in one
// transaction.
func (b *Backend) MoveMatching(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
	if n <= 0 {
		return 0, nil
	}
	moved := 0
	noCalls := ""
	if f.NoRecords {
		noCalls = " AND calls = 0"
	}
	err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		moved = 0
		// A run that changed since it was read is passed over, so read past it.
		after := ""
		for moved < n {
			ids, err := x.unended(f.Flow, f.Pin, noCalls, after, n-moved)
			if err != nil {
				return err
			}
			if len(ids) == 0 {
				return nil
			}
			for _, id := range ids {
				after = id
				if moved == n {
					break
				}
				st, err := x.Run(workflow.RunID(id))
				if err != nil {
					return err
				}
				if st == nil || st.Pin != f.Pin || st.Status.Ended() || f.NoRecords && len(st.Calls) > 0 {
					continue
				}
				if err := x.move(st.Run, version); err != nil {
					return err
				}
				moved++
			}
		}
		return nil
	})
	return moved, err
}

// Query implements backend.Querier: a page by id, read in one snapshot
// that takes no write lock (on SQLite a write transaction would hold the
// database's write lock through the whole scan). Labels are read from the
// label index.
func (b *Backend) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	var page backend.RunPage
	err := b.s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error {
		var err error
		page, err = x.query(q)
		return err
	})
	return page, err
}

// query reads a page of matching runs, without a lock and in chunks. only are
// more conditions on the run row, without arguments.
func (x *sqlTx) query(q backend.RunQuery, only ...string) (backend.RunPage, error) {
	var page backend.RunPage
	f := x.s.matching(q, only)
	chunk := 200
	if q.Limit > 0 {
		chunk = q.Limit + 1
	}
	after := string(q.After)
	for {
		got, err := x.readFiltered(f, after, chunk)
		if err != nil {
			return page, err
		}
		for _, r := range got {
			after = string(r.ID)
			if !labelsMatch(r.Labels, q.Labels) {
				continue
			}
			if q.Limit > 0 && len(page.Runs) == q.Limit {
				page.Next = page.Runs[len(page.Runs)-1].ID
				return page, nil
			}
			page.Runs = append(page.Runs, r)
		}
		if len(got) < chunk {
			return page, nil
		}
	}
}

// runFilter is what a query reads: the tables, the column of the run's id it
// goes by, and its conditions with their arguments.
type runFilter struct {
	from, id string
	where    []string
	args     []any
}

func (f *runFilter) and(cond string, args ...any) {
	f.where, f.args = append(f.where, cond), append(f.args, args...)
}

// matching is the filter of q and the conditions only.
func (s *Store) matching(q backend.RunQuery, only []string) *runFilter {
	f := &runFilter{from: s.name(tblRuns) + " r", id: "id", where: slices.Clone(only)}
	if q.Flow != "" {
		f.and("flow = ?", q.Flow)
	}
	if len(q.Statuses) > 0 {
		f.and("status IN (" + marks(len(q.Statuses)) + ")")
		for _, st := range q.Statuses {
			f.args = append(f.args, string(st))
		}
	}
	if !q.EndedBefore.IsZero() { // ended, and before the cut-off (an unended run stores 0)
		f.and("ended_at > 0")
		f.and("ended_at < ?", nanos(q.EndedBefore))
	}
	s.byLabels(f, q.Labels)
	return f
}

// byLabels adds the labels to f. A query by labels is driven by the label
// index: the first label's rows, in run order, joined to their runs, so the
// read never walks the runs that lack it (a plain scan by id did, on SQLite;
// 6.9). Any other label is one more probe of the index per run found.
func (s *Store) byLabels(f *runFilter, labels map[string]string) {
	for i, k := range slices.Sorted(maps.Keys(labels)) {
		if i == 0 {
			f.from = s.name(tblLabels) + " l JOIN " + s.name(tblRuns) + " r ON r.id = l.run"
			f.id = "l.run"
			f.and("l.name = ?", k)
			f.and("l.value = ?", labels[k])
		} else {
			f.and("id IN (SELECT run FROM "+s.name(tblLabels)+" WHERE name = ? AND value = ?)", k, labels[k])
		}
	}
}

// readFiltered reads the first n runs of f after the id, in the order of their ids.
func (x *sqlTx) readFiltered(f *runFilter, after string, n int) ([]backend.RunRow, error) {
	where := append([]string{"pruned = 0", f.id + " > ?"}, f.where...)
	rows, err := x.tx.QueryContext(x.ctx, x.s.sql("SELECT "+x.s.rowCols()+" FROM "+f.from+" WHERE "+strings.Join(where, " AND ")+" ORDER BY "+f.id+" LIMIT ?"),
		slices.Concat([]any{after}, f.args, []any{n})...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var got []backend.RunRow
	for rows.Next() {
		r, err := scanRow(rows)
		if err != nil {
			return nil, err
		}
		got = append(got, r)
	}
	return got, rows.Err()
}

func labelsMatch(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

// cancelChunk is how many matching runs one transaction of CancelMatching
// reads and cancels: a cancel of 100,000 runs is 200 short writes, each as
// Cancel does, not one that holds every row (6.9).
const cancelChunk = 500

// CancelMatching implements backend.Querier: up to q.Limit matching runs
// (every one when 0), found by a read, then each cancelled as Cancel does, a
// transaction per cancelChunk that reads only those runs. A run that ended
// between the two is left alone; flow and labels never change, so a found
// run still matches. Runs with nothing to cancel are not read, so 0 means
// none is left. An error after an earlier transaction committed is not told:
// the answer is what was cancelled, and the next call meets the error again.
func (b *Backend) CancelMatching(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
	total, limit := 0, q.Limit
	var changes []journal.Change
	for {
		q.Limit = cancelChunk
		if limit > 0 {
			q.Limit = min(cancelChunk, limit-total)
		}
		n, next, cs, err := b.cancelPage(ctx, q)
		if err != nil {
			if total > 0 {
				err = nil
			}
			return total, changes, err
		}
		total, changes = total+n, append(changes, cs...)
		if next == "" || limit > 0 && total >= limit {
			return total, changes, nil
		}
		q.After = next
	}
}

// cancelPage cancels one page of matching runs in one transaction and
// returns the id the next page starts after ("" after the last).
func (b *Backend) cancelPage(ctx context.Context, q backend.RunQuery) (n int, next workflow.RunID, changes []journal.Change, err error) {
	var page backend.RunPage
	err = b.s.read(ctx, laneWork, func(_ context.Context, x *sqlTx) error { // the scan, outside the write
		now, err := x.now()
		if err != nil {
			return err
		}
		asked := "NOT (status = 'running' AND cancel_asked = 1 AND (lease_until = 0 OR lease_until > " + strconv.FormatInt(nanos(now), 10) + "))"
		page, err = x.query(q, "status IN "+unendedStatuses, asked)
		return err
	})
	if err != nil {
		return 0, "", nil, err
	}
	err = b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		n, changes = 0, nil
		// All of the page in one walk (design 6.5), and the parents its ends go to:
		// a page has runs of any depth, in the order of their ids.
		ids := make([]journal.RunID, len(page.Runs))
		for i, r := range page.Runs {
			ids[i] = r.ID
		}
		up, err := x.byParent(ids)
		if err != nil {
			return err
		}
		if err := x.lockFirst(ids, runIDs(slices.Collect(maps.Keys(up)))); err != nil {
			return err
		}
		for _, r := range page.Runs {
			st, err := x.Run(r.ID) // as it is now, under its row's lock
			if err != nil {
				return err
			}
			x.at = time.Time{} // each run's end is read after the wait for its locks
			now, err := x.now()
			if err != nil {
				return err
			}
			over := x.leaseOver(r.ID, now)
			if st == nil || st.Status.Ended() || st.Status == journal.RunRunning && st.CancelAsked && !over {
				continue
			}
			cs, err := b.s.Store.Cancel(ctx, r.ID, now, over)
			if err != nil {
				return err
			}
			n, changes = n+1, append(changes, cs...)
		}
		return nil
	})
	return n, page.Next, changes, err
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

// openStart reads what the start of a root run needs before it is made, on
// Postgres in two statements in place of four: the pause lock with the
// database's time, then the pauses that cover the run with whether its id is
// taken. The second is a statement of its own because a statement sees what
// was committed when it began: one that waited for the lock would not see the
// pause it waited for.
func (x *sqlTx) openStart(nr backend.NewRun) error {
	s := x.s
	if !s.pg() || nr.Parent != nil {
		return nil
	}
	if x.at.IsZero() && s.clock.fixed == nil && !x.pausesHeld {
		var us int64
		q := "SELECT o.us FROM (" + s.clock.query + " AS us) o, (SELECT pg_advisory_xact_lock_shared(hashtext($1))) l"
		if err := x.tx.QueryRowContext(x.ctx, q, s.name(tblPauses)).Scan(&us); err != nil {
			return fmt.Errorf("sqlstore: read the database clock: %w", err)
		}
		x.at, x.pausesHeld = time.UnixMicro(us).UTC(), true
	}
	if err := x.pauseLock(true); err != nil {
		return err
	}
	var paused, taken bool
	q := s.sql("SELECT EXISTS (SELECT 1 FROM " + s.name(tblPauses) + " WHERE (queue = '' AND flow = ?) OR (flow = '' AND queue = ?)), EXISTS (SELECT 1 FROM " + s.name(tblRuns) + " WHERE id = ?)")
	if err := x.tx.QueryRowContext(x.ctx, q, nr.Flow, nr.Queue, string(nr.ID)).Scan(&paused, &taken); err != nil {
		return err
	}
	x.start = &startRead{run: nr.ID, paused: paused, free: !taken}
	return nil
}

// startRead is what openStart read for the run a start is about to make.
type startRead struct {
	run          journal.RunID
	paused, free bool
}

// unendedStatuses are the statuses of a run that has not ended (not done,
// not cancelled): the runs Versions counts. Named, not negated, so the read
// is ranges of the index (status, flow, pin), never a walk of every ended
// run (6.9).
var unendedStatuses = "('" + strings.Join(unended, "', '") + "')"

var unended = []string{string(journal.RunCreated), string(journal.RunQueued), string(journal.RunRunning), string(journal.RunWaiting), string(journal.RunFailed), string(journal.RunChanged)}

// liveStatuses are the statuses of a run that is not stopped: the runs a
// pause writes. A stopped run's paused column is stale until it is live
// again.
var liveStatuses = "('" + string(journal.RunCreated) + "', '" + string(journal.RunQueued) + "', '" +
	string(journal.RunRunning) + "', '" + string(journal.RunWaiting) + "')"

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
