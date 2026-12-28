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

// Prune implements recorder.Store: first the runs past their run age are
// deleted (after the archive took them), a batch per transaction, then the
// calls of the runs past their call age are dropped.
func (s *Store) Prune(ctx context.Context, now time.Time, ret recorder.Retention) (recorder.PruneResult, error) {
	batch, err := ret.BatchSize()
	if err != nil {
		return recorder.PruneResult{}, err
	}
	var res recorder.PruneResult
	for {
		ids, err := s.due(ctx, now, ret, false, batch)
		if err != nil {
			return res, err
		}
		if len(ids) == 0 {
			break
		}
		if err := s.drop(ctx, ids, ret, &res); err != nil {
			return res, err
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
		if err := s.trim(ctx, ids); err != nil {
			return res, err
		}
		res.Trimmed += len(ids)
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

// drop deletes a batch of runs, handing them to the archive first.
func (s *Store) drop(ctx context.Context, ids []workflow.RunID, ret recorder.Retention, res *recorder.PruneResult) error {
	var runs []recorder.Run
	if ret.Archive != nil || s.archiveTable {
		var err error
		if runs, err = s.load(ctx, ids); err != nil {
			return err
		}
	}
	if ret.Archive != nil {
		if err := ret.Archive(ctx, runs); err != nil {
			return fmt.Errorf("sqlrecorder: archive: %w", err)
		}
		res.Archived += len(ids)
	}
	// once the archive took the batch, it is deleted even if ctx ended, so it
	// is not handed over again
	ctx = context.WithoutCancel(ctx)
	err := s.tx(ctx, func(tx *sql.Tx) error {
		if s.archiveTable {
			if err := s.archive(ctx, tx, runs); err != nil {
				return err
			}
		}
		args, in := idArgs(ids)
		for _, t := range []string{"calls", "labels"} {
			if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table(t)+" WHERE run_id IN ("+in+")"), args...); err != nil {
				return err
			}
		}
		_, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("runs")+" WHERE id IN ("+in+")"), args...)
		return err
	})
	if err != nil {
		return err
	}
	res.Deleted += len(ids)
	return nil
}

// trim drops the calls of a batch of runs.
func (s *Store) trim(ctx context.Context, ids []workflow.RunID) error {
	args, in := idArgs(ids)
	return s.tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("calls")+" WHERE run_id IN ("+in+")"), args...); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, s.d.bind("UPDATE "+s.table("runs")+" SET trimmed = 1 WHERE id IN ("+in+")"), args...)
		return err
	})
}

// load reads runs with their calls.
func (s *Store) load(ctx context.Context, ids []workflow.RunID) ([]recorder.Run, error) {
	out := make([]recorder.Run, 0, len(ids))
	for _, id := range ids {
		r, err := s.Run(ctx, id)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

// archive writes runs to the archive table, replacing a run archived before.
func (s *Store) archive(ctx context.Context, tx *sql.Tx, runs []recorder.Run) error {
	for _, r := range runs {
		body, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("archive")+" WHERE id = ?"), string(r.ID)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, s.d.bind("INSERT INTO "+s.table("archive")+" (id, flow, ended, body) VALUES (?, ?, ?, ?)"),
			string(r.ID), r.Flow, nanos(r.Ended), body); err != nil {
			return err
		}
	}
	return nil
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
