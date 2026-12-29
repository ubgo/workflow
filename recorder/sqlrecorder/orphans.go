package sqlrecorder

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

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
		ids, err := scanIDs(rows)
		if err != nil {
			return total, err
		}
		if len(ids) == 0 {
			return total, nil
		}
		n := 0
		err = s.tx(ctx, func(ctx context.Context, tx *sql.Tx, _ func()) error {
			n = 0
			// lock the calls first: a run row inserted meanwhile locks them
			// too, so it is either committed before the statements below
			// read, or inserted after these calls are gone
			if err := s.lockCalls(ctx, tx, ids); err != nil {
				return err
			}
			// read the ages again, now that they are locked: a copy of the
			// run writes its calls before its row, and may have refreshed
			// these since. Such a run keeps every call.
			args, in := idArgs(ids)
			old, err := s.oldOrphans(ctx, tx, in, args, cut)
			if err != nil || len(old) == 0 {
				return err
			}
			// a call that came since is not old, and a run row that came
			// since keeps its calls
			args, in = idArgs(old)
			res, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+calls+" WHERE run_id IN ("+in+") AND seen <= ? AND run_id NOT IN "+
				"(SELECT id FROM "+runs+" WHERE id IN ("+in+"))"), slices.Concat(args, []any{cut}, args)...)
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

// oldOrphans are the runs of a set whose calls are all older than cut.
func (s *Store) oldOrphans(ctx context.Context, tx *sql.Tx, in string, args []any, cut int64) ([]workflow.RunID, error) {
	rows, err := tx.QueryContext(ctx, s.d.bind("SELECT run_id FROM "+s.table("calls")+" WHERE run_id IN ("+in+
		") GROUP BY run_id HAVING MAX(seen) <= ?"), append(args, cut)...)
	if err != nil {
		return nil, err
	}
	return scanIDs(rows)
}
