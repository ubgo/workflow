package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// waitLive is the prune_wait of a final run whose parent is live.
const waitLive = math.MaxInt64

// Prune implements engine.Pruner: up to N final runs that ended before
// Before, oldest first. A kept key keeps its row, marked pruned, with its
// final status and its start input's fingerprint, until KeysBefore; any other run's rows are
// deleted. A child whose parent exists and is live, or ended at or after
// Before, is kept.
func (b *Backend) Prune(ctx context.Context, req engine.PruneRequest) (int, error) {
	if req.N <= 0 {
		return 0, nil
	}
	pruned := 0
	err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		pruned = 0
		vs, err := x.victims(req.Before, req.N)
		if err != nil {
			return err
		}
		for _, v := range vs {
			if err := x.prune(v); err != nil {
				return err
			}
			pruned++
		}
		if pruned < req.N && !req.KeysBefore.IsZero() {
			gone, err := x.forgetKeptKeys(req.KeysBefore, req.N-pruned)
			if err != nil {
				return err
			}
			pruned += gone
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return pruned, nil
}

// victim is a final run Prune may take.
type victim struct {
	id     string
	parent sql.NullString
	kept   bool // its key names it for good
	ref    sql.NullString
	ended  int64
}

// victims finds the oldest n runs to prune. Each final status is read in end
// order through the index (pruned, status, prune_wait, ended_at), first the
// runs that wait for nobody, then those whose parent's end has passed the
// cut-off: rows pruned already (kept keys), failed runs and children that
// wait for their parent are never walked (6.9). A child found to be needed by
// its parent is marked with what it waits for, once.
func (x *sqlTx) victims(before time.Time, n int) ([]victim, error) {
	parents := map[string]int64{}
	var out []victim
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		for _, waited := range []bool{false, true} {
			for got := 0; got < n; {
				read, err := x.pruneScan(status, before, n-got, waited)
				if err != nil {
					return nil, err
				}
				marked := false
				for _, v := range read {
					wait, err := x.waitsFor(v.parent, before, parents)
					if err != nil {
						return nil, err
					}
					if wait == 0 {
						out, got = append(out, v), got+1
						continue
					}
					marked = true
					if _, err := x.tx.ExecContext(x.ctx, x.s.sql("UPDATE "+x.s.name(tblRuns)+" SET prune_wait = ? WHERE id = ?"), wait, v.id); err != nil {
						return nil, err
					}
				}
				if !marked {
					break // every run read is taken, or none is left
				}
				// The runs taken are read again beside new ones: start over
				// from the marks alone.
				out, got = out[:len(out)-got], 0
			}
		}
	}
	slices.SortFunc(out, func(a, b victim) int {
		if a.ended != b.ended {
			return cmp(a.ended, b.ended)
		}
		return strings.Compare(a.id, b.id)
	})
	return out[:min(n, len(out))], nil
}

// pruneScan reads and locks up to n final runs of a status that ended before
// the time: those that wait for no parent, or with waited those whose
// parent's end was before it too.
func (x *sqlTx) pruneScan(status journal.RunStatus, before time.Time, n int, waited bool) ([]victim, error) {
	s := x.s
	q := "SELECT id, parent, keep_key, library, key_ref, ended_at FROM " + s.name(tblRuns) + " WHERE pruned = 0 AND status = ?"
	args := []any{string(status)}
	if waited {
		q, args = q+" AND prune_wait < ?", append(args, nanos(before))
	} else {
		q += " AND prune_wait IS NULL"
	}
	q += " AND ended_at > 0 AND ended_at < ? ORDER BY ended_at, id LIMIT ?" + s.forUpdate()
	rows, err := x.tx.QueryContext(x.ctx, s.sql(q), append(args, nanos(before), n)...)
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

// waitsFor is the prune_wait of a child of parent: waitLive while the parent
// lives, its end when that is at or after before (a reset of it may still
// ask for the child), 0 when the child may go. The parent's row is locked, so
// an end that commits meanwhile either sees the mark and clears it, or is
// seen here. seen keeps the answers of one prune.
func (x *sqlTx) waitsFor(parent sql.NullString, before time.Time, seen map[string]int64) (int64, error) {
	if !parent.Valid {
		return 0, nil
	}
	if w, ok := seen[parent.String]; ok {
		return w, nil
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
	var wait int64
	switch {
	case errors.Is(err, sql.ErrNoRows): // the parent is gone
	case err != nil:
		return 0, err
	case !journal.RunStatus(status).Ended() || ended == 0:
		wait = waitLive
	case ended >= nanos(before):
		wait = ended
	}
	seen[parent.String] = wait
	return wait, nil
}

// prune deletes one run, or all but the row of its kept key. Its children
// wait for it no more.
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
	if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET prune_wait = NULL WHERE parent = ? AND prune_wait IS NOT NULL"), v.id); err != nil {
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
	q := s.sql("SELECT id FROM " + r + " WHERE key_hash = ? OR key_ref = ? ORDER BY CASE WHEN key_hash = ? THEN 0 ELSE 1 END, created_at DESC, id DESC LIMIT 1")
	if err := x.tx.QueryRowContext(x.ctx, q, ref, ref, ref).Scan(&latest); err != nil {
		return err
	}
	if latest != id {
		return nil
	}
	_, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET key_ref = NULL WHERE key_ref = ? AND key_hash IS NULL"), ref)
	return err
}
