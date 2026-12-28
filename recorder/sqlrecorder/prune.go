package sqlrecorder

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// Prune implements recorder.Store: first the calls of runs the store holds
// no row for, once older than the retention's OrphanAge; then the runs past
// their run age are deleted (after the archive took them), a batch per
// transaction; then the calls of the runs past their call age are dropped.
// Each run is locked and checked again inside the transaction that prunes
// it, so a run written meanwhile is kept and two prunes never prune one run
// twice.
func (s *Store) Prune(ctx context.Context, now time.Time, ret recorder.Retention) (recorder.PruneResult, error) {
	batch, err := ret.BatchSize()
	if err != nil {
		return recorder.PruneResult{}, err
	}
	var res recorder.PruneResult
	if res.Orphans, err = s.orphans(ctx, now, ret, batch); err != nil {
		return res, err
	}
	for {
		ids, err := s.due(ctx, now, ret, false, batch)
		if err != nil {
			return res, err
		}
		if len(ids) == 0 {
			break
		}
		n, err := s.drop(ctx, ids, now, ret, &res)
		if err != nil {
			return res, err
		}
		if n == 0 {
			break // another prune took them
		}
	}
	for {
		ids, err := s.due(ctx, now, ret, true, batch)
		if err != nil {
			return res, err
		}
		if len(ids) == 0 {
			return res, nil
		}
		n, err := s.trim(ctx, ids, now, ret)
		if err != nil {
			return res, err
		}
		res.Trimmed += n
		if n == 0 {
			return res, nil
		}
	}
}

// due reads up to batch run ids due for a stage: dropping (trim false) or
// trimming.
func (s *Store) due(ctx context.Context, now time.Time, ret recorder.Retention, trim bool, batch int) ([]workflow.RunID, error) {
	age := func(r recorder.Rule) time.Duration {
		if trim {
			return r.Calls
		}
		return r.Runs
	}
	var ors []string
	var args []any
	flows := slices.Sorted(maps.Keys(ret.PerFlow))
	for _, f := range flows {
		if a := age(ret.PerFlow[f]); a > 0 {
			ors, args = append(ors, "(flow = ? AND ended <= ?)"), append(args, f, nanos(now.Add(-a)))
		}
	}
	if a := age(ret.Rule); a > 0 {
		cond := "ended <= ?"
		if len(flows) > 0 {
			cond = "flow NOT IN (" + marks(len(flows)) + ") AND " + cond
			for _, f := range flows {
				args = append(args, f)
			}
		}
		ors, args = append(ors, "("+cond+")"), append(args, nanos(now.Add(-a)))
	}
	if len(ors) == 0 {
		return nil, nil
	}
	stmt := "SELECT id FROM " + s.table("runs") + " WHERE status IN (?, ?) AND ended <> 0 AND (" + strings.Join(ors, " OR ") + ")"
	args = append([]any{string(workflow.StatusDone), string(workflow.StatusCancelled)}, args...)
	if trim {
		stmt += " AND trimmed = 0"
	}
	stmt += fmt.Sprintf(" ORDER BY ended, id LIMIT %d", batch)
	rows, err := s.db.QueryContext(ctx, s.d.bind(stmt), args...)
	if err != nil {
		return nil, err
	}
	var ids []workflow.RunID
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, workflow.RunID(id))
	}
	return ids, closeRows(rows)
}

// drop deletes a batch of runs, handing them to the archive first, and
// returns how many it deleted.
func (s *Store) drop(ctx context.Context, ids []workflow.RunID, now time.Time, ret recorder.Retention, res *recorder.PruneResult) (int, error) {
	var runs []recorder.Run
	if ret.Archive != nil {
		var err error
		if runs, err = s.load(ctx, ids); err != nil {
			return 0, err
		}
	}
	if ret.Archive != nil {
		if err := ret.Archive(ctx, runs); err != nil {
			return 0, fmt.Errorf("sqlrecorder: archive: %w", err)
		}
		res.Archived += len(runs)
	}
	// once the archive took the batch, it is deleted even if ctx ended, so it
	// is not handed over again
	ctx = context.WithoutCancel(ctx)
	n := 0
	err := s.tx(ctx, func(tx *sql.Tx) error {
		n = 0
		for _, id := range ids {
			r, err := s.lockRun(ctx, tx, id)
			if err != nil {
				return err
			}
			if r == nil {
				continue
			}
			if _, d := ret.Due(*r, now); !d {
				continue // written meanwhile: no longer due
			}
			if s.archiveTable {
				// the run as it stands under the lock, with its newest calls
				if r.Calls, err = s.calls(ctx, tx, id); err != nil {
					return err
				}
				if err := s.archive(ctx, tx, *r); err != nil {
					return err
				}
			}
			for _, t := range []string{"calls", "labels"} {
				if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table(t)+" WHERE run_id = ?"), string(id)); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("runs")+" WHERE id = ?"), string(id)); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	res.Deleted += n
	return n, nil
}

// trim drops the calls of the runs of a batch still due for it, and returns
// how many it trimmed.
func (s *Store) trim(ctx context.Context, ids []workflow.RunID, now time.Time, ret recorder.Retention) (int, error) {
	n := 0
	err := s.tx(ctx, func(tx *sql.Tx) error {
		n = 0
		for _, id := range ids {
			r, err := s.lockRun(ctx, tx, id)
			if err != nil {
				return err
			}
			if r == nil {
				continue
			}
			if t, _ := ret.Due(*r, now); !t {
				continue
			}
			if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("calls")+" WHERE run_id = ?"), string(id)); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, s.d.bind("UPDATE "+s.table("runs")+" SET trimmed = 1 WHERE id = ?"), string(id)); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	return n, err
}

// orphans deletes, a batch at a time, the calls of runs the store holds no
// row for whose latest write is older than the retention's OrphanAge.
func (s *Store) orphans(ctx context.Context, now time.Time, ret recorder.Retention, batch int) (int, error) {
	age, ok := ret.OrphanAge()
	if !ok {
		return 0, nil
	}
	cut := nanos(now.Add(-age))
	calls, runs := s.table("calls"), s.table("runs")
	total := 0
	for {
		rows, err := s.db.QueryContext(ctx, s.d.bind(fmt.Sprintf("SELECT c.run_id FROM %s c LEFT JOIN %s r ON r.id = c.run_id "+
			"WHERE r.id IS NULL GROUP BY c.run_id HAVING MAX(c.seen) <= ? LIMIT %d", calls, runs, batch)), cut)
		if err != nil {
			return total, err
		}
		var ids []workflow.RunID
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return total, err
			}
			ids = append(ids, workflow.RunID(id))
		}
		if err := closeRows(rows); err != nil {
			return total, err
		}
		if len(ids) == 0 {
			return total, nil
		}
		n := 0
		err = s.tx(ctx, func(tx *sql.Tx) error {
			n = 0
			// lock the calls first: a run row inserted meanwhile locks them
			// too, so it is either committed before the check below reads
			// the runs, or inserted after these calls are gone
			if err := s.lockCalls(ctx, tx, ids); err != nil {
				return err
			}
			args, in := idArgs(ids)
			// a run row written meanwhile keeps its calls
			res, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+calls+" WHERE run_id IN ("+in+") AND run_id NOT IN (SELECT id FROM "+
				runs+" WHERE id IN ("+in+"))"), append(args, args...)...)
			if err != nil {
				return err
			}
			c, err := res.RowsAffected()
			n = int(c)
			return err
		})
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, nil
		}
		total += n
	}
}

// load reads runs with their calls.
func (s *Store) load(ctx context.Context, ids []workflow.RunID) ([]recorder.Run, error) {
	out := make([]recorder.Run, 0, len(ids))
	for _, id := range ids {
		r, err := s.Run(ctx, id)
		if errors.Is(err, workflow.ErrNotFound) {
			continue // another prune took it
		}
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// archive writes a run to the archive table, replacing one archived before.
func (s *Store) archive(ctx context.Context, tx *sql.Tx, r recorder.Run) error {
	body, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("archive")+" WHERE id = ?"), string(r.ID)); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, s.d.bind("INSERT INTO "+s.table("archive")+" (id, flow, ended, body) VALUES (?, ?, ?, ?)"),
		string(r.ID), r.Flow, nanos(r.Ended), body)
	return err
}

// Archived reads a run the archive table holds, with its calls.
func (s *Store) Archived(ctx context.Context, id workflow.RunID) (recorder.Run, error) {
	var body []byte
	err := s.db.QueryRowContext(ctx, s.d.bind("SELECT body FROM "+s.table("archive")+" WHERE id = ?"), string(id)).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return recorder.Run{}, fmt.Errorf("%w: sqlrecorder: archived run %s", workflow.ErrNotFound, id)
	}
	if err != nil {
		return recorder.Run{}, err
	}
	var r recorder.Run
	return r, json.Unmarshal(body, &r)
}

func idArgs(ids []workflow.RunID) ([]any, string) {
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = string(id)
	}
	return args, marks(len(ids))
}
