package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Move implements backend.Mover: ErrRunEnded for a run that has ended.
func (b *Backend) Move(ctx context.Context, id workflow.RunID, version int) error {
	return b.s.inTx(ctx, func(x *sqlTx) error { return x.move(id, version) })
}

// move pins the run to another version. A run that waits for a full limit can be
// claimed again: the new version's body may name other keys, or none.
func (x *sqlTx) move(id workflow.RunID, version int) error {
	st, err := x.Run(id)
	switch {
	case err != nil:
		return err
	case st == nil:
		return notFound(id)
	case st.Status.Ended():
		return fmt.Errorf("%w: run %s", journal.ErrRunEnded, id)
	}
	st.Pin = version
	m := x.rows[id]
	m.stale = m.named // the body of the new version may name other keys, or none
	m.unblock()
	x.passWake(m) // of a dead worker: a slot was offered to the version the run leaves
	return nil
}

// ofPin are the first n runs of a pin in the statuses after an id, by id. cond is one
// more condition. Each status is a range of an index of its own: asked for
// together, or with status = ?, Postgres may walk the primary key past the runs
// of every flow. SQLite reads all runs of the status for a range, of whatever flow, and
// gets the plain question. It is one statement, so no run that changes its status is missed.
func (x *sqlTx) ofPin(statuses []string, flow string, pin int, cond, after string, n int) ([]journal.RunID, error) {
	var parts []string
	var args []any
	is := "status = ?"
	if x.s.pg() {
		is = "status >= ? AND status <= ?"
	}
	for i, st := range statuses {
		parts = append(parts, `SELECT id FROM (
			SELECT id
			FROM {runs}
			WHERE `+is+` AND flow = ? AND pin = ? AND pruned = 0`+cond+` AND id > ?
			ORDER BY status, flow, pin, id
			LIMIT ?) s`+strconv.Itoa(i))
		if x.s.pg() {
			args = append(args, st)
		}
		args = append(args, st, flow, pin, after, n)
	}
	q := strings.Join(parts, `
		UNION ALL
		`) + `
		ORDER BY id
		LIMIT ?`
	return queryAll(x, scanOne[journal.RunID], q, append(args, n)...)
}

// MoveMatching implements backend.BulkMover: up to n runs, by id, in one
// transaction; none for an n of 0 or below. The runs it cannot read are told beside the
// number, and stop none of the others.
func (b *Backend) MoveMatching(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
	if n = backend.UpTo(n); n == 0 {
		return 0, nil
	}
	moved, begun := 0, false
	var bad damagedRuns
	statuses, noCalls := unended, ""
	if f.NoRecords { // MoveFilter.Fits looks at the rest, once the run is locked
		statuses, noCalls = unendedIdle, " AND calls = 0"
	}
	err := b.s.inTx(ctx, func(x *sqlTx) error {
		moved, bad = 0, nil
		// A run that changed since it was read is passed over, so read past it.
		after := ""
		var passed []journal.RunID
		for moved < n {
			ids, err := x.ofPin(statuses, f.Flow, f.Pin, noCalls, after, n-moved)
			if err != nil {
				return err
			}
			if len(ids) == 0 {
				if moved == 0 && len(passed) > 0 { // 0 tells the caller that none is left
					return &relockError{moved: passed}
				}
				return nil
			}
			// Roots and children of one flow lie at different depths: all are locked in
			// the lock order first. A second round follows when runs changed since they
			// were read, or cannot be read. If it finds more, all begins again, once, and
			// those of both are locked in one walk. What comes later still is left to the
			// next call: beside steady starts there would be more each time.
			var late []journal.RunID
			if len(x.locks.locked) == 0 {
				err = x.lockFirst(nil, ids)
			} else if late = x.notLocked(ids); len(late) > 0 && !begun {
				begun, err = true, &relockError{moved: late}
			}
			if err != nil {
				return err
			}
			passed = append(passed, late...)
			for _, id := range ids {
				after = string(id)
				if moved == n {
					break
				}
				if slices.Contains(late, id) {
					continue
				}
				st, err := x.Run(id)
				if unread := (*unreadableError)(nil); errors.As(err, &unread) {
					bad = append(bad, unread)
					continue
				}
				if err != nil {
					return err
				}
				if st == nil || !f.Fits(st) {
					continue
				}
				if err := x.move(st.Run, version); err != nil {
					return err
				}
				moved++
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return moved, bad.err()
}
