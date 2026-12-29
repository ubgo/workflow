package sqlrecorder

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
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
	total := 0
	for {
		rows, err := s.db.QueryContext(ctx, s.d.bind(fmt.Sprintf("SELECT c.run_id FROM %s c LEFT JOIN %s r ON r.id = c.run_id "+
			"WHERE r.id IS NULL GROUP BY c.run_id HAVING MAX(c.seen) <= ? LIMIT %d", s.table("calls"), s.table("runs"), batch)), cut)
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
		slices.Sort(ids) // the one order runs are locked in
		n := 0
		err = s.tx(ctx, func(ctx context.Context, tx *sql.Tx, alive func()) error {
			n = 0
			for _, id := range ids {
				alive()
				c, err := s.dropOrphan(ctx, tx, id, cut)
				if err != nil {
					return err
				}
				n += c
			}
			return nil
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

// dropOrphan deletes the calls of a run with no row, when all are older than
// cut, and returns how many. A run that got a row or a newer call since the
// caller looked keeps every call.
func (s *Store) dropOrphan(ctx context.Context, tx *sql.Tx, run workflow.RunID, cut int64) (int, error) {
	// a write that has not committed yet is waited for: one of calls alone
	// (lockRunless), and a run's first row, which locks its calls before it
	// commits. On MySQL, which has no such lock, a call whose write begins
	// after the read below went by its key is not seen: it is kept, but the
	// older ones go.
	if err := s.lockRunless(ctx, tx, run); err != nil {
		return 0, err
	}
	calls, err := s.lockCalls(ctx, tx, run)
	if err != nil {
		return 0, err
	}
	// look again, now that they are locked, in a read of its own: a locking
	// read on Postgres may not show what was committed while it waited, and
	// in a DELETE MySQL may lock the run row it reads
	var newest sql.NullInt64
	if err := tx.QueryRowContext(ctx, s.d.bind("SELECT MAX(seen) FROM "+s.table("calls")+" WHERE run_id = ? AND NOT EXISTS (SELECT 1 FROM "+
		s.table("runs")+" WHERE id = ?)"), string(run), string(run)).Scan(&newest); err != nil {
		return 0, err
	}
	if !newest.Valid || newest.Int64 > cut {
		return 0, nil
	}
	// delete the calls it locked, by name: a DELETE of the whole run would
	// also wait for a call another write is inserting now, and that write may
	// be waiting for one of these
	n := 0
	for part := range slices.Chunk(calls, deleteChunk) {
		args := []any{string(run)}
		for _, c := range part {
			args = append(args, c.Instance, c.Attempt, c.Key)
		}
		res, err := tx.ExecContext(ctx, s.d.bind("DELETE FROM "+s.table("calls")+" WHERE run_id = ? AND ("+
			strings.Repeat("(instance = ? AND attempt = ? AND ckey = ?) OR ", len(part)-1)+"(instance = ? AND attempt = ? AND ckey = ?))"), args...)
		if err != nil {
			return 0, err
		}
		c, err := res.RowsAffected()
		if err != nil {
			return 0, err
		}
		n += int(c)
	}
	return n, nil
}

// deleteChunk bounds the calls one DELETE names.
const deleteChunk = 100

// lockRunless makes the writes of calls whose run has no row, and the prune
// of such calls, take turns, one run at a time. Only Postgres needs and has
// it: there a read does not show, or wait for, a call that is not committed.
func (s *Store) lockRunless(ctx context.Context, tx *sql.Tx, run workflow.RunID) error {
	if s.d.name != Postgres.name {
		return nil
	}
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", lockKey("calls:"+s.prefix+string(run)))
	return err
}
