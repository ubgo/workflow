package sqlrecorder

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder/sqlrecorder/internal/dbconn"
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
	s, deleted := p.s, 0
	err := s.pool.Write(ctx, "prune orphan "+string(run), func(ctx context.Context, tx *dbconn.Conn) error {
		deleted = 0
		// a write that has not committed is waited for: one of calls alone (on
		// Postgres here, on MySQL by the locking read), and a run's first row,
		// which locks its calls before it commits
		if err := s.lockRunless(ctx, tx, run); err != nil {
			return err
		}
		calls, err := s.take(ctx, tx, run, 0)
		if err != nil {
			return err
		}
		has, err := s.hasRun(ctx, tx, run) // now that a first row had to wait or is there
		if err != nil || has || slices.ContainsFunc(calls, func(c taken) bool { return c.seen > cut }) {
			return err
		}
		if err := s.deleteTaken(ctx, tx, run, calls); err != nil {
			return err
		}
		deleted = len(calls)
		return s.noneLeft(ctx, tx, run)
	})
	if err == nil {
		p.res.Orphans += deleted
	}
	return err
}

// hasRun reports whether the run has a row, without a lock: the prune that
// asks holds its calls, and a write that holds the row may want those.
func (s *Store) hasRun(ctx context.Context, tx *dbconn.Conn, run workflow.RunID) (bool, error) {
	var got string
	err := tx.Row(ctx, "SELECT id FROM "+s.table("runs")+" WHERE id = ?", string(run)).Scan(&got)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
