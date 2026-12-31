package sqlrecorder

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
)

// fitRetention names the flows of a retention as the rows do.
func fitRetention(ret recorder.Retention) recorder.Retention {
	per := make(map[string]recorder.Rule, len(ret.PerFlow))
	for flow, rule := range ret.PerFlow {
		per[fit(flow)] = rule
	}
	ret.PerFlow = per
	return ret
}

// due reads a batch of runs, in the order they ended, that are due for a
// stage: dropping (trim false) or trimming.
func (p *pruning) due(ctx context.Context, trim bool, after mark) ([]mark, error) {
	age := func(r recorder.Rule) time.Duration {
		if trim {
			return r.Calls
		}
		return r.Runs
	}
	var ors []string
	var args []any
	flows := slices.Sorted(maps.Keys(p.ret.PerFlow))
	for _, f := range flows {
		if a := age(p.ret.PerFlow[f]); a > 0 {
			ors, args = append(ors, "(flow = ? AND ended <= ?)"), append(args, f, nanos(p.now.Add(-a)))
		}
	}
	if a := age(p.ret.Rule); a > 0 {
		cond := "ended <= ?"
		if len(flows) > 0 {
			cond = "flow NOT IN (" + marks(len(flows)) + ") AND " + cond
			for _, f := range flows {
				args = append(args, f)
			}
		}
		ors, args = append(ors, "("+cond+")"), append(args, nanos(p.now.Add(-a)))
	}
	if len(ors) == 0 {
		return nil, nil
	}
	stmt := "SELECT ended, id FROM " + p.s.table("runs") + " WHERE status IN (?, ?) AND ended <> 0 AND ended >= ? AND (ended > ? OR id > ?) AND (" +
		strings.Join(ors, " OR ") + ")"
	args = append([]any{string(workflow.StatusDone), string(workflow.StatusCancelled), after.at, after.at, string(after.id)}, args...)
	if trim {
		stmt += " AND trimmed <> 1"
	}
	return p.find(ctx, "find runs", stmt+" ORDER BY ended, id", args...)
}

// findWithin bounds a search. That of a large history may take long, but a connection that
// breaks may say nothing, and the prune would wait for ever.
const findWithin = time.Hour

// find reads the batch a query finds.
func (p *pruning) find(ctx context.Context, op, query string, args ...any) (found []mark, err error) {
	until, cancel := p.s.pool.Limit(ctx)
	defer cancel()
	ctx, stop := context.WithTimeout(ctx, findWithin)
	defer stop()
	err = p.s.pool.Read(ctx, until, op, func(ctx context.Context, tx *dbconn.Conn) error {
		found = nil
		return tx.Rows(ctx, func(r dbconn.Scanner) error {
			var m mark
			var id string
			err := r.Scan(&m.at, &id)
			m.id = workflow.RunID(id)
			found = append(found, m)
			return err
		}, fmt.Sprintf("%s LIMIT %d", query, p.batch), args...)
	})
	return found, err
}
