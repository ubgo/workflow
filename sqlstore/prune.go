package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// pruneRead is how many final runs one transaction of a Prune reads.
const pruneRead = 500

// Prune implements engine.Pruner: up to N final runs that ended before
// Before, oldest first. A kept key keeps its row, marked pruned, with its
// final status and its start input's fingerprint, until KeysBefore; any other
// run's rows are deleted. A child whose parent exists and is live, or ended at
// or after Before, is kept.
//
// It is a run of short transactions, each of which keeps what it did: a call
// that is cut off loses nothing, and no other run's row is held for long. With
// an error the answer is what was pruned before it.
func (b *Backend) Prune(ctx context.Context, req engine.PruneRequest) (int, error) {
	pruned := 0
	for more := true; more && pruned < req.N; {
		n := 0
		err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
			var err error
			n, more, err = x.pruneStep(req.Before, min(req.N-pruned, pruneRead))
			return err
		})
		if err != nil {
			return pruned, err
		}
		pruned += n
	}
	if pruned >= req.N || req.KeysBefore.IsZero() {
		return pruned, nil
	}
	gone := 0
	err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) (err error) {
		gone, err = x.forgetKeptKeys(req.KeysBefore, req.N-pruned)
		return err
	})
	if err != nil {
		return pruned, err
	}
	return pruned + gone, nil
}

// victim is a final run Prune may take.
type victim struct {
	id     string
	parent sql.NullString
	kept   bool // its key names it for good
	ref    sql.NullString
	ended  int64
}

// pruneStep reads the oldest final runs that wait for no parent, takes up to
// n of them, and marks the ones whose parent may still ask for them, which no
// later step or prune reads again: a run is read here once. more reports
// whether there may be work left.
//
// A marked child goes with its parent: when a prune comes to a parent that
// ended before the time, it takes the parent's marked children first.
func (x *sqlTx) pruneStep(before time.Time, n int) (pruned int, more bool, err error) {
	var vs []victim
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		got, err := x.victims("status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ? ORDER BY ended_at, id LIMIT ?", string(status), nanos(before), pruneRead)
		if err != nil {
			return 0, false, err
		}
		more = more || len(got) == pruneRead
		vs = append(vs, got...)
	}
	slices.SortFunc(vs, func(a, b victim) int {
		if a.ended != b.ended {
			return cmp(a.ended, b.ended)
		}
		return strings.Compare(a.id, b.id)
	})
	marked, err := x.haveMarked(vs)
	if err != nil {
		return 0, false, err
	}
	left, needed := n, map[string]bool{}
	var wait []string
	for _, v := range vs {
		if marked[v.id] {
			if err := x.takeMarked(v.id, &left); err != nil {
				return 0, false, err
			}
		}
		if left == 0 {
			more = true
			break
		}
		keep, err := x.needs(v.parent, before, needed)
		if err != nil {
			return 0, false, err
		}
		if keep {
			wait = append(wait, v.id)
			continue
		}
		if err := x.prune(v); err != nil {
			return 0, false, err
		}
		left--
	}
	for part := range slices.Chunk(wait, lockChunk) {
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = id
		}
		if _, err := x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+x.s.name(tblRuns)+" SET prune_wait = 1 WHERE id IN ("+marks(len(part))+")"), args...); err != nil {
			return 0, false, err
		}
	}
	return n - left, more, nil
}

// victims reads and locks the runs that match cond and are not pruned yet.
func (x *sqlTx) victims(cond string, args ...any) ([]victim, error) {
	s := x.s
	rows, err := x.tx.QueryContext(x.ctx, s.sql("SELECT id, parent, keep_key, library, key_ref, ended_at FROM "+s.name(tblRuns)+" WHERE pruned = 0 AND "+cond+s.forUpdate()), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []victim
	for rows.Next() {
		var (
			v         victim
			keep, lib int64
		)
		if err := rows.Scan(&v.id, &v.parent, &keep, &lib, &v.ref, &v.ended); err != nil {
			return nil, err
		}
		v.kept = keep == 1 || lib == 1
		out = append(out, v)
	}
	return out, rows.Err()
}

// haveMarked reports which of the runs have children marked to wait for them.
func (x *sqlTx) haveMarked(vs []victim) (map[string]bool, error) {
	out := map[string]bool{}
	for part := range slices.Chunk(vs, lockChunk) {
		args := make([]any, len(part))
		for i, v := range part {
			args[i] = v.id
		}
		ids, err := x.strings("SELECT DISTINCT parent FROM "+x.s.name(tblRuns)+" WHERE parent IN ("+marks(len(part))+") AND prune_wait = 1", args...)
		if err != nil {
			return nil, err
		}
		for _, id := range ids {
			out[id] = true
		}
	}
	return out, nil
}

// takeMarked prunes the marked children of a run that ended before the time,
// each after its own marked children, until none is left or left is 0.
func (x *sqlTx) takeMarked(parent string, left *int) error {
	for *left > 0 {
		kids, err := x.victims("parent = ? AND prune_wait = 1 ORDER BY id LIMIT ?", parent, min(*left, pruneRead))
		if err != nil || len(kids) == 0 {
			return err
		}
		marked, err := x.haveMarked(kids)
		if err != nil {
			return err
		}
		for _, k := range kids {
			if marked[k.id] {
				if err := x.takeMarked(k.id, left); err != nil {
					return err
				}
			}
			if *left == 0 {
				return nil
			}
			if err := x.prune(k); err != nil {
				return err
			}
			*left--
		}
	}
	return nil
}

// needs reports whether a child of parent must stay: the parent exists and is
// live, or ended at or after before, so a reset of it may still ask for the
// child. The parent's row is locked, shared, until this short transaction
// ends. seen keeps the answers of one step.
func (x *sqlTx) needs(parent sql.NullString, before time.Time, seen map[string]bool) (bool, error) {
	if !parent.Valid {
		return false, nil
	}
	if keep, ok := seen[parent.String]; ok {
		return keep, nil
	}
	lock := ""
	if x.s.pg() {
		lock = " FOR SHARE"
	}
	var (
		status string
		ended  int64
	)
	err := x.tx.QueryRowContext(x.ctx, x.s.sql("SELECT status, ended_at FROM "+x.s.name(tblRuns)+" WHERE id = ? AND pruned = 0"+lock), parent.String).Scan(&status, &ended)
	if err != nil && !errors.Is(err, sql.ErrNoRows) { // no row: the parent is gone
		return false, err
	}
	keep := err == nil && (!journal.RunStatus(status).Ended() || ended == 0 || ended >= nanos(before))
	seen[parent.String] = keep
	return keep, nil
}

// prune deletes one run, or all but the row of its kept key.
func (x *sqlTx) prune(v victim) error {
	s := x.s
	r := s.name(tblRuns)
	for _, t := range []string{tblRecords, tblRunLimits, tblLabels} {
		if _, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(t)+" WHERE run = ?"), v.id); err != nil {
			return err
		}
	}
	if err := x.pruneGroups(v.id); err != nil {
		return err
	}
	if v.kept {
		blob, err := x.keptState(v.id)
		if err != nil {
			return err
		}
		_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET pruned = 1, prune_wait = NULL, state = ?, wake_at = NULL, claim_at = NULL WHERE id = ?"), blob, v.id)
		return err
	}
	if v.ref.Valid {
		if err := x.forgetKey(v.id, v.ref.String); err != nil {
			return err
		}
	}
	_, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+r+" WHERE id = ?"), v.id)
	return err
}

// keptState is the state blob a pruned run keeps beside its kept key.
func (x *sqlTx) keptState(id string) ([]byte, error) {
	var blob []byte
	if err := x.tx.QueryRowContext(x.ctx, x.s.sql("SELECT state FROM "+x.s.name(tblRuns)+" WHERE id = ?"), id).Scan(&blob); err != nil {
		return nil, err
	}
	var c core
	if err := json.Unmarshal(blob, &c); err != nil {
		// A row nobody can read never stops the prune. Its key keeps no
		// fingerprint, so a repeat of its start is refused (ErrKeyConflict),
		// never taken for a new run.
		x.s.log.LogAttrs(x.ctx, slog.LevelWarn, "sqlstore: a pruned run's start could not be read", slog.String("run", id), slog.String("error", err.Error()))
		c.State.StartFP = ""
	}
	return json.Marshal(prunedState{InputFP: c.State.StartFP})
}

// forgetKeptKeys deletes up to n rows of pruned runs that ended before the
// time, oldest first: the key is free again and nothing is left of the run,
// so the rows of kept keys do not grow for ever (4.5, D9).
func (x *sqlTx) forgetKeptKeys(before time.Time, n int) (int, error) {
	s := x.s
	r := s.name(tblRuns)
	q := s.sql("DELETE FROM " + r + " WHERE id IN (SELECT id FROM " + r + " WHERE pruned = 1 AND status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ? ORDER BY ended_at, id LIMIT ?)")
	gone := 0
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		if gone >= n {
			break
		}
		res, err := x.tx.ExecContext(x.ctx, q, string(status), nanos(before), n-gone)
		if err != nil {
			return gone, err
		}
		k, _ := res.RowsAffected()
		gone += int(k)
	}
	return gone, nil
}

// forgetKey is the key index's side of pruning a run whose key it does not
// keep: when the run is the one a Get by its key finds, no run is found by
// that key any more (the memory backend's rule).
func (x *sqlTx) forgetKey(id, ref string) error {
	s := x.s
	r := s.name(tblRuns)
	var latest string
	q := s.sql("SELECT id FROM " + r + " WHERE key_hash = ?")
	err := x.tx.QueryRowContext(x.ctx, q, ref).Scan(&latest)
	if errors.Is(err, sql.ErrNoRows) {
		q = s.sql("SELECT id FROM " + r + " WHERE key_ref = ? ORDER BY created_at DESC, id DESC LIMIT 1")
		err = x.tx.QueryRowContext(x.ctx, q, ref).Scan(&latest)
	}
	if err != nil {
		return err
	}
	if latest != id {
		return nil
	}
	_, err = x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET key_ref = NULL WHERE key_ref = ? AND key_hash IS NULL"), ref)
	return err
}
