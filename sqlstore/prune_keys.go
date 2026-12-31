package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"

	"github.com/ubgo/workflow/journal"
)

// leaveGone leaves a goneTable row for a run about to be pruned that others
// point at.
func (x *sqlTx) leaveGone(v victim) error {
	s := x.s
	for _, cond := range waiting {
		var id string
		err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT id FROM "+s.name(tblRuns)+" WHERE "+cond), v.id, 1).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		_, err = x.tx.ExecContext(x.ctx, s.sql("INSERT INTO "+s.name(tblGone)+" (run, ended_at) VALUES (?, ?) ON CONFLICT (run) DO NOTHING"), v.id, v.ended)
		return err
	}
	return nil
}

// tellAll tells the runs that point at pruned ones, a goneTable row at a time,
// pruneRead runs to a transaction. told reports whether it told any. A row
// whose last runs another write holds stays for the next prune.
func (b *Backend) tellAll(ctx context.Context) (told bool, err error) {
	after := ""
	for {
		var (
			gone string
			n    int
		)
		err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) (err error) {
			gone, n, err = x.tell(after)
			return err
		})
		if err != nil || gone == "" {
			return told, err
		}
		if told = told || n > 0; n == 0 {
			after = gone // told, or left: on to the next
		}
	}
}

// tell takes the first goneTable row after the id and tells up to pruneRead
// of the runs that point at it: a child may go, and a run it made keeps its
// key as long after the maker's end as after its own. With none left to tell
// the row is deleted.
func (x *sqlTx) tell(after string) (gone string, n int, err error) {
	s := x.s
	r := s.name(tblRuns)
	var ended int64
	err = x.tx.QueryRowContext(x.ctx, s.sql("SELECT run, ended_at FROM "+s.name(tblGone)+" WHERE run > ? ORDER BY run LIMIT 1"+s.skipLocked()), after).Scan(&gone, &ended)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, nil
	}
	if err != nil {
		return "", 0, err
	}
	sets := []string{"prune_wait = NULL", ""}
	// A pruned row has no use of its own end but this: it is the key's.
	sets[1] = "key_until = ?, prune_wait = CASE WHEN pruned = 1 THEN NULL ELSE prune_wait END, ended_at = CASE WHEN pruned = 1 AND ended_at < ? THEN ? ELSE ended_at END"
	left := false
	for i, cond := range waiting {
		ids, err := x.strings("SELECT id FROM "+r+" WHERE "+cond+s.skipLocked(), gone, pruneRead)
		if err != nil {
			return "", 0, err
		}
		if len(ids) == 0 {
			var id string
			err := x.tx.QueryRowContext(x.ctx, s.sql("SELECT id FROM "+r+" WHERE "+cond), gone, 1).Scan(&id)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return "", 0, err
			}
			left = left || err == nil // held by another write
			continue
		}
		var args []any
		if i == 1 {
			args = []any{ended, ended, ended}
		}
		for _, id := range ids {
			args = append(args, id)
		}
		if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET "+sets[i]+" WHERE id IN ("+marks(len(ids))+")"), args...); err != nil {
			return "", 0, err
		}
		n += len(ids)
	}
	if n > 0 || left {
		return gone, n, nil
	}
	_, err = x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+s.name(tblGone)+" WHERE run = ?"), gone)
	return gone, 0, err
}

// forgetKeptKeys deletes up to n rows of pruned runs that ended before the
// time, oldest first: the key is free again and nothing is left of the run,
// so the rows of kept keys do not grow for ever (4.5, D9). The row of a key
// another run made waits marked while that run exists, and then has the later
// of the two ends; while a pruned run has not told the ones it made, none is
// forgotten, which the statement that deletes reads. A row in other hands is
// left for the next prune.
func (x *sqlTx) forgetKeptKeys(before time.Time, n int) (int, error) {
	s := x.s
	r := s.name(tblRuns)
	q := "SELECT id FROM " + r + " WHERE pruned = 1 AND status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ? ORDER BY prune_wait, ended_at, id LIMIT ?" + s.skipLocked()
	gone := 0
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		if gone >= n {
			break
		}
		ids, err := x.strings(q, string(status), nanos(before), n-gone)
		if err != nil {
			return gone, err
		}
		for part := range slices.Chunk(ids, lockChunk) {
			args := make([]any, len(part))
			for i, id := range part {
				args[i] = id
			}
			res, err := x.tx.ExecContext(x.ctx, s.sql("DELETE FROM "+r+" WHERE id IN ("+marks(len(part))+") AND NOT EXISTS (SELECT 1 FROM "+s.name(tblGone)+")"), args...)
			if err != nil {
				return gone, err
			}
			k, _ := res.RowsAffected()
			gone += int(k)
		}
	}
	return gone, nil
}

// forgetKey is the key index's side of pruning a run whose key it does not
// keep: when the run is the one a Get by its key finds, no run is found by
// that key any more (the memory backend's rule). It answers false, and changes
// nothing, when another write holds one of the key's older runs: the run stays,
// the latest of its key, for the next prune, since a prune never waits.
func (x *sqlTx) forgetKey(id, ref string) (free bool, err error) {
	s := x.s
	r := s.name(tblRuns)
	latest, err := x.strings("SELECT id FROM "+r+" WHERE key_hash = ?", ref)
	if err == nil && len(latest) == 0 {
		latest, err = x.strings("SELECT id FROM "+r+" WHERE key_ref = ? ORDER BY created_at DESC, id DESC LIMIT 1", ref)
	}
	if err != nil || len(latest) == 0 || latest[0] != id { // none: the latest went before, and took the key's side with it
		return err == nil, err
	}
	const olds = " WHERE key_ref = ? AND key_hash IS NULL"
	all, err := x.strings("SELECT id FROM "+r+olds, ref)
	if err != nil {
		return false, err
	}
	if s.pg() { // these alone: a later run of the key keeps its side
		mine, err := x.strings("SELECT id FROM "+r+olds+s.skipLocked(), ref)
		if err != nil {
			return false, err
		}
		slices.Sort(all)
		slices.Sort(mine)
		if !slices.Equal(all, mine) {
			return false, nil
		}
	}
	for part := range slices.Chunk(all, lockChunk) {
		args := make([]any, len(part))
		for i, id := range part {
			args[i] = id
		}
		if _, err := x.tx.ExecContext(x.ctx, s.sql("UPDATE "+r+" SET key_ref = NULL WHERE id IN ("+marks(len(part))+")"), args...); err != nil {
			return false, err
		}
	}
	return true, nil
}
