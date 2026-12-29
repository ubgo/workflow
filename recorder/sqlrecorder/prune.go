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
// their run age are deleted (after the archive took them); then the calls of
// the runs past their call age are dropped. Each run is locked, checked
// again and pruned in a transaction of its own, so a run no longer due is
// kept, one that changed since the retention's Archive took it is handed
// over again before it is deleted, no lock is held for longer than one run
// takes, and two prunes never prune one run twice. A run whose commit landed
// though its answer was lost is pruned but not counted.
func (s *Store) Prune(ctx context.Context, now time.Time, ret recorder.Retention) (recorder.PruneResult, error) {
	var res recorder.PruneResult
	batch, err := ret.BatchSize()
	if err != nil {
		return res, err
	}
	ret = fitRetention(ret)
	if age, ok := ret.OrphanAge(); ok {
		cut := nanos(now.Add(-age))
		err = batches(func() ([]workflow.RunID, error) { return s.orphans(ctx, cut, batch) }, func(ids []workflow.RunID) error {
			for _, id := range ids {
				if err := s.dropOrphan(ctx, id, cut, &res.Orphans); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err != nil {
		return res, err
	}
	if err = batches(func() ([]workflow.RunID, error) { return s.due(ctx, now, ret, false, batch) }, func(ids []workflow.RunID) error {
		return s.drop(ctx, ids, now, ret, &res)
	}); err != nil {
		return res, err
	}
	return res, batches(func() ([]workflow.RunID, error) { return s.due(ctx, now, ret, true, batch) }, func(ids []workflow.RunID) error {
		for _, id := range ids {
			if err := s.trim(ctx, id, now, ret, &res.Trimmed); err != nil {
				return err
			}
		}
		return nil
	})
}

// batches calls prune for each batch next finds, until it finds none, or the
// one before again: those changed meanwhile, and are the next Prune's. It
// goes by what is there and not by what prune did, which a lost answer hides.
func batches(next func() ([]workflow.RunID, error), prune func(ids []workflow.RunID) error) error {
	var last []workflow.RunID
	for {
		ids, err := next()
		if err != nil || len(ids) == 0 || slices.Equal(ids, last) {
			return err
		}
		if err := prune(ids); err != nil {
			return err
		}
		last = ids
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
	return s.ids(ctx, "find runs", stmt, args...)
}

// ids reads the run ids a query finds, for a prune.
func (s *Store) ids(ctx context.Context, op, query string, args ...any) (ids []workflow.RunID, err error) {
	err = s.read(ctx, op, func(ctx context.Context, tx *sql.Conn) error {
		ids = nil
		rows, err := tx.QueryContext(ctx, s.d.bind(query), args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, workflow.RunID(id))
		}
		return closeRows(rows)
	})
	return ids, err
}
