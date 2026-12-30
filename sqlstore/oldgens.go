package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// errHeld leaves a run's old generations to the next prune: another write holds
// a row they need.
var errHeld = errors.New("sqlstore: held by another write")

// pruneOld prunes the old generations of up to N live runs (design 4.18), the
// oldest first, each run in a transaction of its own. A run with nothing to
// prune yet (a run below it is live) is read once per call.
func (b *Backend) pruneOld(ctx context.Context, req engine.PruneRequest) error {
	s := b.s
	left, at, after := req.N, int64(0), ""
	for left > 0 {
		var ids []string
		var ends []int64
		err := s.query(ctx, "SELECT id, old_gen FROM "+s.name(tblRuns)+" WHERE old_gen >= ? AND old_gen < ? AND (old_gen > ? OR id > ?) ORDER BY old_gen, id LIMIT ?",
			[]any{at, nanos(req.Before), at, after, pruneRead}, func(rows *sql.Rows) error {
				var id string
				var end int64
				if err := rows.Scan(&id, &end); err != nil {
					return err
				}
				ids, ends = append(ids, id), append(ends, end)
				return nil
			})
		if err != nil || len(ids) == 0 {
			return err
		}
		for i, id := range ids {
			if left == 0 {
				return nil
			}
			at, after = ends[i], id
			took := false
			err := s.inTx(ctx, func(_ context.Context, x *sqlTx) (err error) {
				took, err = x.pruneGenerations(journal.RunID(id), req.Before)
				return err
			})
			var bad *unreadableError
			switch {
			case errors.As(err, &bad): // one row nobody can read never stops the prune
				s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a run's old generations stay: a run could not be read", slog.String("run", id), slog.String("error", err.Error()))
			case errors.Is(err, errHeld):
			case err != nil:
				return err
			case took:
				left--
			}
		}
	}
	return nil
}

// pruneGenerations prunes a run's old generations, reports whether there were
// any to prune, and lets go of the children only they named. It waits for no
// row: the run's lock comes before its children's, against the lock order.
func (x *sqlTx) pruneGenerations(id journal.RunID, before time.Time) (bool, error) {
	s := x.s
	if x.locked[id] = true; s.pg() {
		got, err := x.strings("SELECT id FROM "+s.name(tblRuns)+" WHERE id = ?"+s.skipLocked(), string(id))
		if err != nil {
			return false, err
		}
		if len(got) == 0 {
			return false, errHeld
		}
	}
	x.peekDown() // the runs below are read without a lock
	st, err := x.Run(id)
	if err != nil || st == nil {
		return false, err
	}
	got, err := journal.PruneOld(x, st, before)
	if err != nil || len(got.Instances) == 0 {
		return false, err
	}
	if err := x.pruneGroupsOf(id, got.Instances); err != nil {
		return false, err
	}
	free := make([]string, len(got.LetGo))
	for i, id := range got.LetGo {
		free[i] = string(id)
	}
	for part := range slices.Chunk(free, lockChunk) {
		in := " WHERE id IN (" + marks(len(part)) + ")"
		if s.pg() {
			there, err := x.strings("SELECT id FROM "+s.name(tblRuns)+in, anys(part)...)
			if err != nil {
				return false, err
			}
			mine, err := x.strings("SELECT id FROM "+s.name(tblRuns)+in+s.skipLocked(), anys(part)...)
			if err != nil {
				return false, err
			}
			if len(mine) < len(there) {
				return false, errHeld
			}
		}
		if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblRuns)+" SET let_go = 1, prune_wait = NULL"+in+" AND pruned = 0"), anys(part)...); err != nil {
			return false, err
		}
	}
	return true, nil
}

// pruneGroupsOf deletes the groups a run opened in the generations. Every child
// of them is final, so no end is on its way.
func (x *sqlTx) pruneGroupsOf(run journal.RunID, instances []string) error {
	s := x.s
	groups, err := x.strings("SELECT grp FROM "+s.name(tblGroups)+" WHERE parent = ?", string(run))
	if err != nil {
		return err
	}
	for _, g := range groups {
		if a, ok := journal.ParseAddress(g); !ok || !slices.Contains(instances, a.Instance) {
			continue
		}
		for _, t := range []string{tblGroupEnds, tblGroupParts, tblGroups} {
			if _, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(t)+" WHERE parent = ? AND grp_hash = ?"), string(run), hashKey(g)); err != nil {
				return err
			}
		}
	}
	return nil
}
