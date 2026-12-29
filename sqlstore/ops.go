package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// Move implements engine.Mover.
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
	return nil
}

// MoveMatching implements engine.BulkMover: up to n runs, by id, in one
// transaction.
func (b *Backend) MoveMatching(ctx context.Context, f engine.MoveFilter, version, n int) (int, error) {
	if n <= 0 {
		return 0, nil
	}
	moved := 0
	err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		moved = 0
		s := x.s
		// a run with records is passed over in Go, so read past it
		after := ""
		for moved < n {
			ids, err := x.strings("SELECT id FROM "+s.name(tblRuns)+" WHERE flow = ? AND pin = ? AND status IN "+unendedStatuses+" AND pruned = 0 AND id > ? ORDER BY id LIMIT ?",
				f.Flow, f.Pin, after, n-moved+claimSlack)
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

// Query implements engine.Querier: a page by id, read in one snapshot
// that takes no write lock (on SQLite a write transaction would hold the
// database's write lock through the whole scan). Labels are matched on the
// loaded state.
func (b *Backend) Query(ctx context.Context, q engine.RunQuery) (engine.RunPage, error) {
	var page engine.RunPage
	err := b.s.read(ctx, func(_ context.Context, x *sqlTx) error {
		var err error
		page, err = x.query(q)
		return err
	})
	return page, err
}

// query reads a page of matching runs. Rows are read without a lock and
// in chunks, since labels are matched in Go.
func (x *sqlTx) query(q engine.RunQuery) (engine.RunPage, error) {
	s := x.s
	var page engine.RunPage
	where := []string{"pruned = 0", "id > ?"}
	args := []any{string(q.After)}
	if q.Flow != "" {
		where = append(where, "flow = ?")
		args = append(args, q.Flow)
	}
	if len(q.Statuses) > 0 {
		where = append(where, "status IN ("+marks(len(q.Statuses))+")")
		for _, st := range q.Statuses {
			args = append(args, string(st))
		}
	}
	if !q.EndedBefore.IsZero() { // ended, and before the cut-off (an unended run stores 0)
		where = append(where, "ended_at > 0", "ended_at < ?")
		args = append(args, nanos(q.EndedBefore))
	}
	names := make([]string, 0, len(q.Labels))
	for k := range q.Labels {
		names = append(names, k)
	}
	sort.Strings(names)
	// A query by labels is driven by the label index: the first label's
	// rows, in run order, joined to their runs, so the read never walks the
	// runs that lack it (a plain scan by id did, on SQLite; 6.9). Any other
	// label is one more probe of the index per run found.
	from, order := s.name(tblRuns), "id"
	for i, k := range names {
		if i == 0 {
			from = s.name(tblLabels) + " l JOIN " + s.name(tblRuns) + " r ON r.id = l.run"
			order = "l.run"
			where[1] = "l.run > ?"
			where = append(where, "l.name = ?", "l.value = ?")
		} else {
			where = append(where, "id IN (SELECT run FROM "+s.name(tblLabels)+" WHERE name = ? AND value = ?)")
		}
		args = append(args, k, q.Labels[k])
	}
	cols := rowCols
	if len(names) > 0 {
		cols = "r." + strings.ReplaceAll(rowCols, ", ", ", r.")
	}
	chunk := 200
	if q.Limit > 0 {
		chunk = q.Limit + 1
	}
	after := string(q.After)
	for {
		args[0] = after
		rows, err := x.tx.QueryContext(x.ctx, s.sql("SELECT "+cols+" FROM "+from+" WHERE "+strings.Join(where, " AND ")+" ORDER BY "+order+" LIMIT ?"),
			append(args, chunk)...)
		if err != nil {
			return page, err
		}
		var got []engine.RunRow
		for rows.Next() {
			r, err := scanRow(rows)
			if err != nil {
				rows.Close()
				return page, err
			}
			got = append(got, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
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

func labelsMatch(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

// CancelMatching implements engine.Querier: the matching runs, found by
// Query's read, then each cancelled as Cancel does in one transaction that
// reads only those runs. A run that ended between the two is left alone;
// flow and labels never change, so a found run still matches.
func (b *Backend) CancelMatching(ctx context.Context, q engine.RunQuery) (int, error) {
	total := 0
	for {
		page := q
		page.Limit = cancelChunk
		if q.Limit > 0 {
			page.Limit = min(cancelChunk, q.Limit-total)
		}
		n, next, err := b.cancelPage(ctx, page)
		total += n
		if err != nil || next == "" || q.Limit > 0 && total >= q.Limit {
			return total, err
		}
		q.After = next
	}
}

// cancelChunk is how many matching runs one transaction of CancelMatching
// reads and cancels: a cancel of 100,000 runs is 200 short writes, each as
// Cancel does, not one that holds every row (6.9).
const cancelChunk = 500

// cancelPage cancels one page of matching runs in one transaction and
// returns the id the next page starts after ("" after the last).
func (b *Backend) cancelPage(ctx context.Context, q engine.RunQuery) (int, workflow.RunID, error) {
	page, err := b.Query(ctx, q) // the scan, outside the write
	if err != nil {
		return 0, "", err
	}
	n := 0
	err = b.s.inTx(ctx, func(ctx context.Context, x *sqlTx) error {
		n = 0
		now, err := x.now()
		if err != nil {
			return err
		}
		for _, r := range page.Runs {
			st, err := x.lockDown(r.ID) // as it is now, under its row's lock, its subtree first (design 6.5)
			if err != nil {
				return err
			}
			if st == nil || st.Status.Ended() || st.Status == journal.RunRunning && st.CancelAsked {
				continue
			}
			if err := b.s.Store.Cancel(ctx, r.ID, now); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	return n, page.Next, err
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
	if !x.s.pg() {
		return nil
	}
	fn := "pg_advisory_xact_lock"
	if shared {
		fn += "_shared"
	}
	_, err := x.tx.ExecContext(x.ctx, "SELECT "+fn+"(hashtext($1))", x.s.name(tblPauses))
	return err
}

// pausedFor reports whether a pause covers a new run of the flow and queue.
// On Postgres it first takes the pause lock shared, so a SetPaused never
// runs between this read and the commit that writes the run: it waits, and
// its UPDATE then sees the run (SQLite serialises every write anyway).
// unendedStatuses are the statuses of a run that has not ended (not done,
// not cancelled): the runs Versions counts. Named, not negated, so the read
// is ranges of the index (status, flow, pin), never a walk of every ended
// run (6.9).
var unendedStatuses = "('" + string(journal.RunCreated) + "', '" + string(journal.RunQueued) + "', '" + string(journal.RunRunning) + "', '" +
	string(journal.RunWaiting) + "', '" + string(journal.RunFailed) + "', '" + string(journal.RunChanged) + "')"

// liveStatuses are the statuses of a run that is not stopped: the runs a
// pause writes. A stopped run's paused column is stale until it is live
// again.
var liveStatuses = "('" + string(journal.RunCreated) + "', '" + string(journal.RunQueued) + "', '" +
	string(journal.RunRunning) + "', '" + string(journal.RunWaiting) + "')"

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

// SetPaused implements engine.Pauser: the pause row and the paused column
// of every run it covers, in one write. A target that names both a queue
// and a flow is kept and covers no run, as in the memory backend.
func (b *Backend) SetPaused(ctx context.Context, t engine.PauseTarget, paused bool) error {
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
		q = "UPDATE " + r + " SET claim_at = " + s.claimSQL() + " WHERE " + cover
		res, err := x.tx.ExecContext(x.ctx, s.sql(q), arg)
		if err != nil {
			return err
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

// Paused implements engine.Pauser.
func (b *Backend) Paused(ctx context.Context) ([]engine.PauseTarget, error) {
	s := b.s
	rows, err := s.db.QueryContext(s.whole(ctx), "SELECT queue, flow FROM "+s.name(tblPauses))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []engine.PauseTarget
	for rows.Next() {
		var t engine.PauseTarget
		if err := rows.Scan(&t.Queue, &t.Flow); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Flow+"\x00"+out[i].Queue < out[j].Flow+"\x00"+out[j].Queue })
	return out, rows.Err()
}

// Prune implements engine.Pruner: up to n final runs that ended before
// the time, oldest first. A kept key keeps its row, marked pruned, with
// its final status and nothing else; any other run's rows are deleted. A
// child a live run points at is kept.
func (b *Backend) Prune(ctx context.Context, before time.Time, n int) (int, error) {
	if n <= 0 {
		return 0, nil
	}
	pruned := 0
	err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		pruned = 0
		s := x.s
		r := s.name(tblRuns)
		// a child is pointed at by its parent while the parent is live: the
		// parent column of the child names it
		// One read per final status, in end order through the index
		// (pruned, status, ended_at): rows pruned already (kept keys) and
		// failed runs are never walked (6.9). The oldest n of both are taken.
		// held is 1 for a run whose parent is live (not done or cancelled):
		// it is marked prune_wait and the scan never reads it again until
		// the parent ends (6.9; M3 final review, I3).
		q := s.sql("SELECT id, keep_key, library, key_ref, ended_at, CASE WHEN EXISTS (SELECT 1 FROM " + r + " p WHERE p.id = c.parent AND p.status NOT IN ('done', 'cancelled') AND p.pruned = 0) THEN 1 ELSE 0 END" +
			" FROM " + r + " c WHERE pruned = 0 AND status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ?" +
			" ORDER BY ended_at, id LIMIT ?" + s.forUpdate())
		mark := s.sql("UPDATE " + r + " SET prune_wait = 1 WHERE id = ?")
		type victim struct {
			id    string
			kept  bool
			ref   sql.NullString
			ended int64
		}
		var vs []victim
		for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
			for got := 0; got < n; {
				rows, err := x.tx.QueryContext(x.ctx, q, string(status), nanos(before), n-got)
				if err != nil {
					return err
				}
				var (
					read int
					held []string
				)
				for rows.Next() {
					var (
						v               victim
						keep, lib, hold int64
					)
					if err := rows.Scan(&v.id, &keep, &lib, &v.ref, &v.ended, &hold); err != nil {
						rows.Close()
						return err
					}
					read++
					if hold == 1 {
						held = append(held, v.id)
						continue
					}
					v.kept = keep == 1 || lib == 1
					vs = append(vs, v)
					got++
				}
				rows.Close()
				if err := rows.Err(); err != nil {
					return err
				}
				for _, id := range held {
					if _, err := x.tx.ExecContext(x.ctx, mark, id); err != nil {
						return err
					}
				}
				if len(held) == 0 || read == 0 {
					break // every run read is taken, or none is left
				}
			}
		}
		slices.SortFunc(vs, func(a, b victim) int {
			if a.ended != b.ended {
				return cmp(a.ended, b.ended)
			}
			return strings.Compare(a.id, b.id)
		})
		vs = vs[:min(n, len(vs))]
		for _, v := range vs {
			for _, t := range []string{tblRecords, tblRunLimits, tblLabels} {
				if _, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(t)+" WHERE run = ?"), v.id); err != nil {
					return err
				}
			}
			if err := x.pruneGroups(v.id); err != nil {
				return err
			}
			if !v.kept && v.ref.Valid {
				if err := x.forgetKey(v.id, v.ref.String); err != nil {
					return err
				}
			}
			q := "DELETE FROM " + r + " WHERE id = ?"
			if v.kept {
				q = "UPDATE " + r + " SET pruned = 1, state = ?, wake_at = NULL, claim_at = NULL WHERE id = ?"
			}
			args := []any{v.id}
			if v.kept {
				args = []any{[]byte("{}"), v.id}
			}
			if _, err := x.tx.ExecContext(x.ctx, s.sql(q), args...); err != nil {
				return err
			}
			pruned++
		}
		if pruned < n {
			gone, err := x.forgetKeptKeys(n - pruned)
			if err != nil {
				return err
			}
			pruned += gone
		}
		return nil
	})
	return pruned, err
}

// forgetKeptKeys deletes up to n rows of pruned runs whose kept key's
// window (WithKeptKeys, 90 days by default, as engine.KeptKeys) has passed
// since the run ended, oldest first: the key is free again and nothing is
// left of the run, so the rows of kept keys do not grow for ever (4.5, D9).
func (x *sqlTx) forgetKeptKeys(n int) (int, error) {
	s := x.s
	now, err := x.now()
	if err != nil {
		return 0, err
	}
	r := s.name(tblRuns)
	q := s.sql("DELETE FROM " + r + " WHERE id IN (SELECT id FROM " + r + " WHERE pruned = 1 AND status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ? ORDER BY ended_at, id LIMIT ?)")
	gone := 0
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		if gone >= n {
			break
		}
		res, err := x.tx.ExecContext(x.ctx, q, string(status), nanos(now.Add(-s.keptKeys)), n-gone)
		if err != nil {
			return gone, err
		}
		k, _ := res.RowsAffected()
		gone += int(k)
	}
	return gone, nil
}

// forgetKey is the key index's side of pruning a run whose key it does not
// keep: when the run is the one a Get by its key finds, no run is found by
// that key any more (the memory backend's rule).
func (x *sqlTx) forgetKey(id, ref string) error {
	s := x.s
	r := s.name(tblRuns)
	var latest string
	q := s.sql("SELECT id FROM " + r + " WHERE key_hash = ? OR key_ref = ? ORDER BY CASE WHEN key_hash = ? THEN 0 ELSE 1 END, created_at DESC, id DESC LIMIT 1")
	if err := x.tx.QueryRowContext(x.ctx, q, ref, ref, ref).Scan(&latest); err != nil {
		return err
	}
	if latest != id {
		return nil
	}
	_, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET key_ref = NULL WHERE key_ref = ? AND key_hash IS NULL"), ref)
	return err
}
