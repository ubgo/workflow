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
// oldest first, each run in a transaction of its own. It takes at most half of
// the time the call has, and one run at most a quarter: a run that fails, or is
// too slow, is logged and left, and never stops the prune of the others or of
// whole runs.
func (b *Backend) pruneOld(ctx context.Context, req engine.PruneRequest) error {
	s := b.s
	one := time.Duration(0)
	if end, ok := ctx.Deadline(); ok {
		one = time.Until(end) / 4
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*one)
		defer cancel()
	}
	left, at, after := req.N, int64(0), ""
	for left > 0 && ctx.Err() == nil {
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
		if err != nil && ctx.Err() == nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		for i, id := range ids {
			if left == 0 || ctx.Err() != nil {
				return nil
			}
			at, after = ends[i], id
			took, err := b.pruneRun(ctx, journal.RunID(id), req.Before, one)
			switch {
			case errors.Is(err, errHeld):
			case err != nil:
				s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a run's old generations stay until the next prune", slog.String("run", id), slog.String("error", err.Error()))
			case took:
				left--
			}
		}
	}
	return nil
}

func (b *Backend) pruneRun(ctx context.Context, id journal.RunID, before time.Time, within time.Duration) (took bool, err error) {
	if within > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, within)
		defer cancel()
	}
	err = b.s.inTx(ctx, func(_ context.Context, x *sqlTx) (err error) {
		took, err = x.pruneGenerations(id, before)
		return err
	})
	return took, err
}

// pruneGenerations prunes a run's old generations, reports whether there were
// any to prune, and lets go of the children only they named. It waits for no
// row: the run's lock comes before its children's, against the lock order, so
// every row it writes is taken with SKIP LOCKED before the first change.
func (x *sqlTx) pruneGenerations(id journal.RunID, before time.Time) (bool, error) {
	s := x.s
	if err := x.take(tblRuns, "id", "id = ?", string(id)); err != nil {
		return false, err
	}
	st, err := x.Run(id)
	if err != nil || st == nil {
		return false, err
	}
	got, err := journal.PruneOld(st, before, x.allFinal)
	if err != nil || len(got.Instances) == 0 {
		return false, err
	}
	free := make([]string, len(got.LetGo))
	for i, id := range got.LetGo {
		free[i] = string(id)
	}
	slices.Sort(free)
	for part := range slices.Chunk(free, lockChunk) {
		if err := x.take(tblRuns, "id", "id IN ("+marks(len(part))+")", anys(part)...); err != nil {
			return false, err
		}
	}
	groups, err := x.groupsOf(id, got.Instances)
	if err != nil {
		return false, err
	}
	of := func(part []string) (string, []any) {
		return "parent = ? AND grp_hash IN (" + marks(len(part)) + ")", append([]any{string(id)}, anys(part)...)
	}
	for part := range slices.Chunk(groups, lockChunk) {
		where, args := of(part)
		for _, t := range []string{tblGroupParts, tblGroups} { // the order an end takes them in
			if err := x.take(t, "grp_hash", where, args...); err != nil {
				return false, err
			}
		}
	}
	for part := range slices.Chunk(groups, lockChunk) {
		where, args := of(part)
		for _, t := range []string{tblGroupEnds, tblGroupParts, tblGroups} {
			if _, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(t)+" WHERE "+where), args...); err != nil {
				return false, err
			}
		}
	}
	for part := range slices.Chunk(free, lockChunk) {
		if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+s.name(tblRuns)+" SET let_go = 1, prune_wait = NULL WHERE id IN ("+marks(len(part))+") AND pruned = 0"), anys(part)...); err != nil {
			return false, err
		}
	}
	return true, nil
}

// take locks rows without waiting: errHeld when another write holds one.
func (x *sqlTx) take(table, col, where string, args ...any) error {
	if !x.s.pg() {
		return nil
	}
	q := "SELECT " + col + " FROM " + x.s.name(table) + " WHERE " + where
	mine, err := x.strings(q+x.s.skipLocked(), args...)
	if err != nil {
		return err
	}
	there, err := x.strings(q, args...)
	if err == nil && len(mine) < len(there) {
		return errHeld
	}
	return err
}

// groupsOf are the hashes of the groups a run opened in the generations.
func (x *sqlTx) groupsOf(run journal.RunID, instances []string) ([]string, error) {
	groups, err := x.strings("SELECT grp FROM "+x.s.name(tblGroups)+" WHERE parent = ? ORDER BY grp_hash", string(run))
	if err != nil {
		return nil, err
	}
	var out []string
	for _, g := range groups {
		if a, ok := journal.ParseAddress(g); ok && slices.Contains(instances, a.Instance) {
			out = append(out, hashKey(g))
		}
	}
	return out, nil
}

// allFinal reports whether every one of the runs, and every run below them, is
// final or gone. It locks none: a done run that an operator resets at the same
// moment is reset after this prune.
func (x *sqlTx) allFinal(ids []journal.RunID) (bool, error) {
	r := x.s.name(tblRuns)
	for part := range slices.Chunk(ids, lockChunk) {
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = string(id)
		}
		live, err := x.strings("WITH RECURSIVE below (id, status) AS (SELECT id, status FROM "+r+" WHERE id IN ("+marks(len(part))+") AND pruned = 0"+
			" UNION SELECT c.id, c.status FROM below b JOIN "+r+" c ON c.parent = b.id WHERE +c.pruned = 0)"+ // the plus: SQLite reads the children by parent, not every run by pruned
			" SELECT id FROM below WHERE status NOT IN ('"+string(journal.RunDone)+"', '"+string(journal.RunCancelled)+"') LIMIT 1", args...)
		if err != nil || len(live) > 0 {
			return false, err
		}
	}
	return true, nil
}
