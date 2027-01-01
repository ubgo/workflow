package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// leaveGone leaves a row in the gone table for a run about to be pruned, when
// another run points at it.
func (x *sqlTx) leaveGone(v victim) error {
	for _, p := range waiting {
		var id string
		err := x.queryRow("SELECT id FROM {runs} WHERE "+p.where, v.id, 1).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		_, err = x.exec("INSERT INTO {gone} (run, ended_at) VALUES (?, ?) ON CONFLICT (run) DO NOTHING", v.id, v.ended)
		return err
	}
	return nil
}

// tellAll tells the runs that point at pruned ones that these are gone, pruneRead
// runs to a transaction. told reports whether it told any. A run that another write
// holds is told by the next prune.
func (b *Backend) tellAll(ctx context.Context) (told bool, err error) {
	after := ""
	for {
		var (
			gone string
			n    int
		)
		err := b.s.inTx(ctx, func(x *sqlTx) (err error) {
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

// tell takes the first pruned run after the id from the gone table, "" when there
// is none, and tells up to pruneRead runs that point at it: a child may go now, and
// a run it made keeps its key as long after the maker's end as after its own. When
// none is left to tell, the row is deleted.
func (x *sqlTx) tell(after string) (gone string, n int, err error) {
	s := x.s
	var ended int64
	var nums dbx.Numbers
	q := "SELECT run, ended_at FROM {gone} WHERE run > ? ORDER BY run LIMIT 1" + s.skipLocked()
	err = x.queryRow(q, after).Scan(&gone, nums.Into("ended_at", &ended))
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, nil
	}
	if err != nil {
		return "", 0, err
	}
	if err := nums.Take(); err != nil { // the keys it kept may live longer then, never less
		now, err2 := x.now()
		if err2 != nil {
			return "", 0, err2
		}
		s.warnUnread(x.ctx, "sqlstore: when a pruned run ended cannot be read; now is taken in its place", err,
			slog.String("run", gone), slog.String("column", "ended_at"))
		ended = nanos(now)
	}
	left := false
	for _, p := range waiting {
		ids, err := x.strings("SELECT id FROM {runs} WHERE "+p.where+s.skipLocked(), gone, pruneRead)
		if err != nil {
			return "", 0, err
		}
		if len(ids) == 0 {
			var id string
			err := x.queryRow("SELECT id FROM {runs} WHERE "+p.where, gone, 1).Scan(&id)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return "", 0, err
			}
			left = left || err == nil // held by another write
			continue
		}
		q = "UPDATE {runs} SET " + p.set + " WHERE id IN (" + marks(len(ids)) + ")"
		if _, err := x.exec(q, append(p.args(ended), stringArgs(ids)...)...); err != nil {
			return "", 0, err
		}
		n += len(ids)
	}
	if n > 0 || left {
		return gone, n, nil
	}
	_, err = x.exec("DELETE FROM {gone} WHERE run = ?", gone)
	return gone, 0, err
}

// forgetKeptKeys deletes up to n rows of pruned runs that ended before the time,
// the oldest first: their keys are free again. The row of a key another run made
// waits while that run is there, and then counts from the later of the two ends. So
// none is deleted while the pruned run that made it has yet to tell it, which the
// statement itself checks.
func (x *sqlTx) forgetKeptKeys(before time.Time, n int) (int, error) {
	q := `SELECT id
		FROM {runs}
		WHERE pruned = 1 AND status = ? AND prune_wait IS NULL AND ended_at > 0 AND ended_at < ?
		ORDER BY prune_wait, ended_at, id
		LIMIT ?` + x.s.skipLocked()
	gone := 0
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		if gone >= n {
			break
		}
		ids, err := x.strings(q, string(status), nanos(before), n-gone)
		if err != nil {
			return gone, err
		}
		err = inChunks(ids, func(in string, args []any) error {
			k, err := x.exec("DELETE FROM {runs} WHERE id IN ("+in+") AND NOT EXISTS (SELECT 1 FROM {gone} g WHERE g.run = made_by)", args...)
			gone += int(k)
			return err
		})
		if err != nil {
			return gone, err
		}
	}
	return gone, nil
}

// forgetKey makes sure that no older run is found by the key of a run about to be
// pruned: when that run is the latest of its key, the older ones lose the key too.
// The run itself keeps it, since it may have to stay after all. free is false, and
// nothing is changed, when another write holds one of them; forgot says that they
// have lost it. A run that a dead operator held for a reset is one like the others.
func (x *sqlTx) forgetKey(id, ref string) (free, forgot bool, err error) {
	now, err := x.now()
	if err != nil {
		return false, false, err
	}
	latest, err := x.strings("SELECT id FROM {runs} WHERE key_hash = ? AND NOT "+endedHoldSQL, ref, nanos(now))
	if err == nil && len(latest) == 0 {
		q := `SELECT id
			FROM {runs}
			WHERE key_ref = ?
			ORDER BY created_at DESC, id DESC
			LIMIT 1`
		latest, err = x.strings(q, ref)
	}
	if err != nil || len(latest) == 0 || latest[0] != id { // none: the latest went before, and took the key's side with it
		return err == nil, false, err
	}
	olds, free, err := x.lockNoWait(tblRuns, "id", "key_ref = ? AND (key_hash IS NULL OR "+endedHoldSQL+") AND id <> ?", ref, nanos(now), id)
	if err != nil || !free {
		return false, false, err
	}
	err = inChunks(olds, func(in string, args []any) error { // these alone: a later run of the key keeps its side
		_, err := x.exec("UPDATE {runs} SET key_ref = NULL, key_hash = NULL WHERE id IN ("+in+")", args...)
		return err
	})
	return err == nil, err == nil, err
}
