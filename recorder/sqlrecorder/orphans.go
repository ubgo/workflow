package sqlrecorder

import (
	"context"
	"database/sql"

	"github.com/ubgo/workflow"
)

// orphans deletes the calls of runs the store holds no row for, once none is
// younger than the retention's OrphanAge.
func (p *pruning) orphans(ctx context.Context) error {
	age, ok := p.ret.OrphanAge()
	if !ok {
		return nil
	}
	cut := nanos(p.now.Add(-age))
	return p.pass(func(after mark) ([]mark, error) {
		return p.find(ctx, "find orphans", "SELECT MAX(c.seen), c.run_id FROM "+p.s.table("calls")+" c LEFT JOIN "+p.s.table("runs")+" r ON r.id = c.run_id "+
			"WHERE r.id IS NULL AND c.run_id > ? GROUP BY c.run_id HAVING MAX(c.seen) <= ? ORDER BY c.run_id", string(after.id), cut)
	}, func(ids []workflow.RunID) error {
		return p.each(ctx, ids, func(ctx context.Context, id workflow.RunID) error { return p.dropOrphan(ctx, id, cut) })
	})
}

// dropOrphan deletes the calls of a run with no row, when none was written
// after cut, and counts them. A run that got a row or a newer call since
// orphans looked keeps every call.
func (p *pruning) dropOrphan(ctx context.Context, run workflow.RunID, cut int64) error {
	s := p.s
	var deleted int64
	err := s.write(ctx, "prune orphan "+string(run), func(ctx context.Context, tx *conn) error {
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
		if err := tx.row(ctx, "SELECT MAX(seen) FROM "+s.table("calls")+" WHERE run_id = ? AND NOT EXISTS (SELECT 1 FROM "+
			s.table("runs")+" WHERE id = ?)", string(run), string(run)).Scan(&newest); err != nil {
			return err
		}
		if !newest.Valid || newest.Int64 > cut {
			return nil
		}
		res, err := tx.exec(ctx, s.deleteOf("calls")+" AND seen <= ?", string(run), cut)
		if err != nil {
			return err
		}
		deleted, err = res.RowsAffected()
		return err
	})
	if err == nil {
		p.res.Orphans += int(deleted)
	}
	return err
}
