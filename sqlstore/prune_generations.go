package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// errHeld leaves a run's old generations to the next prune: another write holds
// a row they need.
var errHeld = errors.New("sqlstore: held by another write")

// pruneOld prunes the old generations of up to N live runs (design 4.18), the
// oldest first, each run in a transaction of its own. It takes at most half of
// the time the call has, and one run at most a quarter: a run that fails, or is
// too slow, is logged and put off, and never stops the prune of the others, now or
// at the next call, or of whole runs.
func (b *Backend) pruneOld(ctx context.Context, req backend.PruneRequest) error {
	s := b.s
	one, whole := time.Duration(0), ctx
	if end, ok := ctx.Deadline(); ok {
		one = time.Until(end) / 4
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*one)
		defer cancel()
	}
	left, at, after := req.N, int64(0), ""
	for left > 0 && ctx.Err() == nil {
		runs, err := s.withOldGenerations(ctx, req.Before, at, after)
		if err != nil && ctx.Err() == nil {
			return err
		}
		if len(runs) == 0 {
			return nil
		}
		for _, r := range runs {
			if left == 0 || ctx.Err() != nil {
				return nil
			}
			at, after = r.end, r.id
			took, err := b.pruneRunGenerations(ctx, journal.RunID(r.id), req.Before, one)
			switch {
			case errors.Is(err, errHeld):
			case err != nil && ctx.Err() != nil: // no time left: that says nothing about this run
			case err != nil:
				s.log.LogAttrs(ctx, slog.LevelWarn, "sqlstore: a run's old generations stay for now",
					slog.String("run", r.id), slog.String("error", err.Error()))
				b.putOff(whole, r, req.Before.Add(putOffFor))
			case took:
				left--
			}
		}
	}
	return nil
}

// oldGeneration is a run with generations that ended, and when the oldest did.
type oldGeneration struct {
	id  string
	end int64
}

// withOldGenerations are the next pruneRead runs with a generation that ended
// before the time, the oldest first, after the run after, whose own ended at at.
func (s *Store) withOldGenerations(ctx context.Context, before time.Time, at int64, after string) (out []oldGeneration, err error) {
	q := `SELECT id, old_gen
		FROM {runs}
		WHERE old_gen >= ? AND old_gen < ? AND (old_gen > ? OR id > ?)
		ORDER BY old_gen, id
		LIMIT ?`
	err = s.query(ctx, q, []any{at, nanos(before), at, after, pruneRead}, func(rows *sql.Rows) error {
		var r oldGeneration
		if err := rows.Scan(&r.id, &r.end); err != nil {
			return err
		}
		out = append(out, r)
		return nil
	})
	return out, err
}

// putOffFor is how long a run whose old generations could not be pruned is left
// alone: long enough that it costs the prunes nothing, short enough for a cause
// that goes away.
const putOffFor = time.Hour

// putOff leaves such a run to the prunes of generations that ended after the
// time, or to the first one after its next write.
func (b *Backend) putOff(ctx context.Context, r oldGeneration, until time.Time) {
	s := b.s
	_ = s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		q := `UPDATE {runs}
			SET old_gen = ?
			WHERE id IN (SELECT id FROM {runs} WHERE id = ? AND old_gen = ?` + s.skipLocked() + `)`
		_, err := x.exec(q, nanos(until), r.id, r.end)
		return err
	}) // best effort: it is tried again at the next call then
}

// pruneRunGenerations is pruneGenerations in a transaction of its own, which has
// within to finish; 0 is no bound of its own.
func (b *Backend) pruneRunGenerations(
	ctx context.Context, id journal.RunID, before time.Time, within time.Duration,
) (took bool, err error) {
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
	if err := x.lockOrHeld(tblRuns, "id", "id = ?", string(id)); err != nil {
		return false, err
	}
	st, err := x.Run(id)
	if err != nil || st == nil {
		return false, err
	}
	got, err := journal.PruneOld(st, before, journal.Below{Final: x.allFinal, GaveBack: x.gaveBack})
	if err != nil || len(got.Instances) == 0 {
		return false, err
	}
	free := slices.Sorted(slices.Values(got.LetGo))
	err = inChunks(free, func(in string, args []any) error { return x.lockOrHeld(tblRuns, "id", "id IN ("+in+")", args...) })
	if err != nil {
		return false, err
	}
	groups, err := x.groupsOf(id, got.Instances)
	if err != nil {
		return false, err
	}
	of := func(in string, args []any) (string, []any) {
		return "parent = ? AND grp_hash IN (" + in + ")", append([]any{string(id)}, args...)
	}
	err = inChunks(groups, func(in string, args []any) error {
		where, args := of(in, args)
		for _, t := range []string{tblGroupParts, tblGroups} { // the order an end takes them in
			if err := x.lockOrHeld(t, "grp_hash", where, args...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	err = inChunks(groups, func(in string, args []any) error {
		where, args := of(in, args)
		return x.deleteGroups(where, args...)
	})
	if err != nil {
		return false, err
	}
	err = inChunks(free, func(in string, args []any) error {
		_, err := x.exec("UPDATE {runs} SET let_go = 1, prune_wait = NULL WHERE id IN ("+in+") AND pruned = 0", args...)
		return err
	})
	return err == nil, err
}

// lockNoWait locks the rows of a table that where finds and answers col of each,
// without waiting: free is false when another write holds one of them, or one
// changed meanwhile. SQLite has nothing to lock: they are only read.
func (x *sqlTx) lockNoWait(table, col, where string, args ...any) (rows []string, free bool, err error) {
	q := "SELECT " + col + " FROM " + x.s.name(table) + " WHERE " + where
	rows, err = x.strings(q, args...)
	if err != nil || len(rows) == 0 || !x.s.pg() {
		return rows, err == nil, err
	}
	mine, err := x.strings(q+x.s.skipLocked(), args...)
	if err != nil {
		return nil, false, err
	}
	slices.Sort(rows)
	slices.Sort(mine)
	return rows, slices.Equal(rows, mine), nil
}

// lockOrHeld is lockNoWait for a prune that cannot go on without the rows:
// errHeld when another write holds one. On SQLite it reads nothing.
func (x *sqlTx) lockOrHeld(table, col, where string, args ...any) error {
	if !x.s.pg() {
		return nil
	}
	_, free, err := x.lockNoWait(table, col, where, args...)
	if err == nil && !free {
		return errHeld
	}
	return err
}

// groupsOf are the hashes of the groups a run opened in the generations.
func (x *sqlTx) groupsOf(run journal.RunID, instances []string) ([]string, error) {
	groups, err := x.strings("SELECT grp FROM {groups} WHERE parent = ? ORDER BY grp_hash", string(run))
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

// belowAll is a recursive query of every run at and below n given ones, but the
// pruned ones. The plus: SQLite reads the children by parent, not every run by
// pruned.
func (x *sqlTx) belowAll(n int) string {
	return `WITH RECURSIVE below (id, status) AS (
			SELECT id, status
			FROM {runs}
			WHERE id IN (` + marks(n) + `) AND pruned = 0
			UNION
			SELECT c.id, c.status
			FROM below b
			JOIN {runs} c ON c.parent = b.id
			WHERE +c.pruned = 0)`
}

// allFinal reports whether every one of the runs, and every run below them, is
// final or gone. It locks none: a done run that an operator resets at the same
// moment is reset after this prune.
func (x *sqlTx) allFinal(ids []journal.RunID) (bool, error) {
	for part := range slices.Chunk(ids, lockChunk) {
		q := x.belowAll(len(part)) + `
		SELECT id
		FROM below
		WHERE status NOT IN ('` + string(journal.RunDone) + `', '` + string(journal.RunCancelled) + `')
		LIMIT 1`
		live, err := x.strings(q, stringArgs(part)...)
		if err != nil || len(live) > 0 {
			return false, err
		}
	}
	return true, nil
}

// gaveBack reports whether one of the runs, or one below them, gave something
// back or may have. The database finds the runs that speak of a compensation at
// all, which are few; the journal judges those. It locks none, as allFinal.
func (x *sqlTx) gaveBack(ids []journal.RunID) (bool, error) {
	has := func(col string) string { // the bytes of the argument are in col
		if x.s.pg() {
			return "position(CAST(? AS bytea) in " + col + ") > 0"
		}
		return "instr(" + col + ", ?) > 0"
	}
	for part := range slices.Chunk(ids, lockChunk) {
		q := x.belowAll(len(part)) + `
		SELECT b.id
		FROM below b
		WHERE EXISTS (SELECT 1 FROM {records} c WHERE c.run = b.id AND ` + has("c.data") + `)
			OR EXISTS (SELECT 1 FROM {runs} r WHERE r.id = b.id AND ` + has("r.state") + `)`
		some, err := x.strings(q, append(stringArgs(part), []byte(`"compensates":`), []byte(`"gaveBack":`))...)
		if err != nil {
			return false, err
		}
		for _, id := range some {
			blob, _, recs, err := x.peek(journal.RunID(id))
			if err != nil {
				return false, err
			}
			if blob == nil {
				continue // pruned since
			}
			st, err := join(blob, recs)
			if err != nil {
				return false, err
			}
			if st.GaveBack() {
				return true, nil
			}
		}
	}
	return false, nil
}
