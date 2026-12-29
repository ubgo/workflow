package sqlrecorder

import (
	"context"
	"database/sql"
	"fmt"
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
			// too before it is committed, so either the read below sees it,
			// or these calls are gone by then
			if err := s.lockCalls(ctx, tx, ids); err != nil {
				return err
			}
			// check again, now that they are locked: a copy of the run writes
			// its calls before its row, and may have refreshed these since.
			// Such a run keeps every call.
			args, in := idArgs(ids)
			old, err := s.stillOrphans(ctx, tx, in, args, cut)
			if err != nil || len(old) == 0 {
				return err
			}
			// a call that came since is not old
			args, in = idArgs(old)
			res, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+calls+" WHERE run_id IN ("+in+") AND seen <= ?"), append(args, cut)...)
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

// stillOrphans are the runs of a set with no row whose calls are all older
// than cut. It is a read of its own, not part of the DELETE, where MySQL may
// lock the run rows it reads: whoever holds one may want these calls.
func (s *Store) stillOrphans(ctx context.Context, tx *sql.Tx, in string, args []any, cut int64) ([]workflow.RunID, error) {
	rows, err := tx.QueryContext(ctx, s.d.bind("SELECT c.run_id FROM "+s.table("calls")+" c LEFT JOIN "+s.table("runs")+
		" r ON r.id = c.run_id WHERE r.id IS NULL AND c.run_id IN ("+in+") GROUP BY c.run_id HAVING MAX(c.seen) <= ?"), append(args, cut)...)
	if err != nil {
		return nil, err
	}
	return scanIDs(rows)
}
