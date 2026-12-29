package sqlrecorder

import (
	"context"
	"database/sql"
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
// it, so a run no longer due is kept, one that changed since the retention's
// Archive took it is handed over again before it is deleted, and two prunes
// never prune one run twice.
func (s *Store) Prune(ctx context.Context, now time.Time, ret recorder.Retention) (recorder.PruneResult, error) {
	batch, err := ret.BatchSize()
	if err != nil {
		return recorder.PruneResult{}, err
	}
	ret = fitRetention(ret)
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
			break // another prune took them, or each changed meanwhile: the next prune's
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

// fitRetention names the flows of a retention as the rows do.
func fitRetention(ret recorder.Retention) recorder.Retention {
	per := make(map[string]recorder.Rule, len(ret.PerFlow))
	for flow, rule := range ret.PerFlow {
		per[fit(flow)] = rule
	}
	ret.PerFlow = per
	return ret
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
	return scanIDs(rows)
}

func idArgs(ids []workflow.RunID) ([]any, string) {
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = string(id)
	}
	return args, marks(len(ids))
}

// scanIDs reads rows of one run id each, and closes them.
func scanIDs(rows *sql.Rows) ([]workflow.RunID, error) {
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
