package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// errHeld says that another write holds a row a prune needs. The prune leaves that
// run to the next one.
var errHeld = errors.New("sqlstore: held by another write")

// pruneOld prunes the old generations of up to N live runs, the oldest first, each
// run in a transaction of its own. A run that fails or is too slow is logged and put
// off, and stops nothing else: one run has at most a quarter of the time the call
// has, and all of them half, so whole runs are pruned too.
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
		var nums dbx.Numbers
		if err := rows.Scan(&r.id, nums.Into("old_gen", &r.end)); err != nil {
			return err
		}
		if err := nums.Take(); err != nil {
			s.warnUnread(ctx, "sqlstore: a run's old generations stay until its row is mended", err,
				slog.String("run", r.id), slog.String("column", "old_gen"))
			return nil
		}
		out = append(out, r)
		return nil
	})
	return out, err
}

// putOffFor is how long a run whose old generations could not be pruned is left
// alone.
const putOffFor = time.Hour

// putOff leaves such a run alone until a prune reaches generations that ended at
// until, or until the run's next write.
func (b *Backend) putOff(ctx context.Context, r oldGeneration, until time.Time) {
	s := b.s
	_ = s.inTx(ctx, func(x *sqlTx) error {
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
	err = b.s.inTx(ctx, func(x *sqlTx) (err error) {
		took, err = x.pruneGenerations(id, before)
		return err
	})
	return took, err
}

// pruneGenerations prunes a run's old generations and reports whether it had any.
// Children that only they named are marked as forgotten. It locks the run before its
// children, against the lock order (lockorder.go), so it waits for no row, and has
// them all before the first change: errHeld when another write holds one.
func (x *sqlTx) pruneGenerations(id journal.RunID, before time.Time) (bool, error) {
	if err := x.lockOrHeld(tblRuns, "id", "id = ?", string(id)); err != nil {
		return false, err
	}
	st, err := x.Run(id)
	if err != nil || st == nil {
		return false, err
	}
	got, err := journal.PruneOld(st, before, journal.Below{Final: x.allFinal, GaveBack: x.gaveBack, Open: x.openBelow})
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
		_, err := x.exec("UPDATE {runs} SET let_go = 1, prune_wait = "+noParent+" WHERE id IN ("+in+") AND pruned = 0", args...)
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

// groupsOf are the hashes of the groups a run opened in the given generations.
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

// belowAll starts a query that can read "below": every run at and below n given
// ones that is not pruned. Its arguments are their ids. The plus keeps SQLite from
// finding the children by a condition that nearly every run fits. CROSS JOIN is SQLite's way to
// say which table it reads first: with JOIN it may read every run, or every record, and look
// for each of them in below.
func (x *sqlTx) belowAll(n int) string {
	return `WITH RECURSIVE below (id, status) AS (
			SELECT id, status
			FROM {runs}
			WHERE id IN (` + marks(n) + `) AND pruned = 0
			UNION
			SELECT c.id, c.status
			FROM below b
			CROSS JOIN {runs} c
			WHERE c.parent = b.id AND +c.pruned = 0)`
}

// allFinal reports whether the runs, and all runs below them, are final or gone. It
// locks none: a done run that an operator resets at this moment counts as reset
// after the prune.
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

// gaveBack reports whether one of the runs, or one below them, gave something back
// or may have. The database finds the runs whose rows speak of a compensation,
// which are few, and the journal judges those. It locks none.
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

// openBelow reads the runs, and every run below them, in one statement each part, so that a
// generation with very many children is not read run by run. It locks none.
func (x *sqlTx) openBelow(ids []journal.RunID) (func(journal.RunID) (*journal.RunState, error), error) {
	blobs, recs := map[journal.RunID][]byte{}, map[journal.RunID]map[int64]*journal.Stored{}
	for part := range slices.Chunk(ids, lockChunk) {
		q := x.belowAll(len(part)) + `
		SELECT b.id, -1, r.state
		FROM below b
		CROSS JOIN {runs} r
		WHERE r.id = b.id
		UNION ALL
		SELECT b.id, c.rev, c.data
		FROM below b
		CROSS JOIN {records} c
		WHERE c.run = b.id`
		if err := x.readBelow(q, stringArgs(part), blobs, recs); err != nil {
			return nil, err
		}
	}
	return func(id journal.RunID) (*journal.RunState, error) {
		if blobs[id] == nil {
			return nil, nil
		}
		return join(blobs[id], recs[id])
	}, nil
}

// readBelow puts what q finds into blobs, and the records, by run and rev, into recs.
func (x *sqlTx) readBelow(q string, args []any, blobs map[journal.RunID][]byte, recs map[journal.RunID]map[int64]*journal.Stored) error {
	rows, err := x.queryRows(q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var rev int64
		var data []byte
		var nums dbx.Numbers
		if err := rows.Scan(&id, nums.Into("rev", &rev), &data); err != nil {
			return err
		}
		run := journal.RunID(id)
		if err := nums.Take(); err != nil {
			return &unreadableError{run: run, err: fmt.Errorf("a record: %w", err)}
		}
		if rev < 0 {
			blobs[run] = data
			continue
		}
		if recs[run] == nil {
			recs[run] = map[int64]*journal.Stored{}
		}
		if recs[run][rev], err = record(run, rev, data); err != nil {
			return err
		}
	}
	return rows.Err()
}
