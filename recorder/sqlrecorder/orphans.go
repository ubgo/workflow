package sqlrecorder

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/ubgo/workflow"
)

// orphans reads up to batch ids of runs the store holds calls of, none
// written after cut, and no row.
func (s *Store) orphans(ctx context.Context, cut int64, batch int) ([]workflow.RunID, error) {
	return s.ids(ctx, "find orphans", fmt.Sprintf("SELECT c.run_id FROM %s c LEFT JOIN %s r ON r.id = c.run_id "+
		"WHERE r.id IS NULL GROUP BY c.run_id HAVING MAX(c.seen) <= ? ORDER BY c.run_id LIMIT %d", s.table("calls"), s.table("runs"), batch), cut)
}

// dropOrphan deletes the calls of a run with no row, when none was written
// after cut, and adds how many to n. A run that got a row or a newer call
// since orphans looked keeps every call.
func (s *Store) dropOrphan(ctx context.Context, run workflow.RunID, cut int64, n *int) error {
	var deleted int64
	err := s.write(ctx, "prune orphans", func(ctx context.Context, tx *sql.Conn) error {
		deleted = 0
		// a write that has not committed yet is waited for: one of calls alone
		// (lockRunless), and a run's first row, which locks its calls before
		// it commits. On MySQL, which has no such lock, a call whose write
		// begins after this read went by its key is not seen below: it is
		// kept, but the older ones go.
		if err := s.lockRunless(ctx, tx, run); err != nil {
			return err
		}
		if err := s.lockCalls(ctx, tx, run); err != nil {
			return err
		}
		// look again, now that they are locked, in a read of its own: a
		// locking read on Postgres may not show what was committed while it
		// waited, and in a DELETE MySQL may lock the run row it reads
		var newest sql.NullInt64
		if err := tx.QueryRowContext(ctx, s.d.bind("SELECT MAX(seen) FROM "+s.table("calls")+" WHERE run_id = ? AND NOT EXISTS (SELECT 1 FROM "+
			s.table("runs")+" WHERE id = ?)"), string(run), string(run)).Scan(&newest); err != nil {
			return err
		}
		if !newest.Valid || newest.Int64 > cut {
			return nil
		}
		res, err := tx.ExecContext(ctx, s.d.bind(s.deleteOf("calls")+" AND seen <= ?"), string(run), cut)
		if err != nil {
			return err
		}
		deleted, err = res.RowsAffected()
		return err
	})
	if err == nil {
		*n += int(deleted)
	}
	return err
}

// deleteOf is the SQL that deletes a run's rows of calls or labels.
func (s *Store) deleteOf(table string) string {
	if s.d.byRun != "" {
		return "DELETE t FROM " + s.table(table) + " t" + s.d.byRun + " WHERE run_id = ?"
	}
	return "DELETE FROM " + s.table(table) + " WHERE run_id = ?"
}
