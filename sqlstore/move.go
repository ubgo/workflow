package sqlstore

import (
	"context"
	"errors"
	"fmt"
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

// moveChunk is how many runs one transaction of MoveMatching moves. It locks each until
// it commits, running ones too, whose renewals wait for it. On SQLite every write waits.
const moveChunk = 500

// MoveMatching implements backend.BulkMover: up to n runs, by id, moveChunk to a
// transaction; none for an n of 0 or below. An error after a part that committed comes with
// what was moved before it. The runs it cannot read are told beside the number, and stop
// none of the others.
func (b *Backend) MoveMatching(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
	n = backend.UpTo(n)
	total, after := 0, ""
	var bad damagedRuns
	for total < n {
		p, err := b.movePart(ctx, f, version, after, min(moveChunk, n-total))
		if err != nil {
			return total, err
		}
		total, bad = total+p.n, append(bad, p.bad...)
		if p.last == "" {
			break
		}
		after = p.last
	}
	return total, bad.err()
}

// movedPart is what movePart did.
type movedPart struct {
	n    int         // the runs it moved
	last string      // the next part begins after this run; "" when none was left
	bad  damagedRuns // the runs it could not read
}

// movePart moves the first n runs after an id, in one transaction. One that changed since
// it was read, and does not fit any more, is passed over.
func (b *Backend) movePart(ctx context.Context, f backend.MoveFilter, version int, after string, n int) (out movedPart, err error) {
	statuses, noCalls := unended, ""
	if f.NoRecords { // MoveFilter.Fits looks at the rest, once the run is locked
		statuses, noCalls = unendedIdle, " AND calls = 0"
	}
	err = b.s.inTx(ctx, func(x *sqlTx) error {
		out = movedPart{} // the transaction may run again
		ids, err := x.ofPin(statuses, f.Flow, f.Pin, noCalls, after, n)
		if err != nil {
			return err
		}
		// Roots and children of one flow lie at different depths: all are locked in the
		// lock order, before the first is moved.
		if err := x.lockFirst(nil, ids); err != nil {
			return err
		}
		for _, id := range ids {
			out.last = string(id)
			st, err := x.Run(id)
			if unread := (*unreadableError)(nil); errors.As(err, &unread) {
				out.bad = append(out.bad, unread)
				continue
			}
			if err != nil {
				return err
			}
			if st == nil || !f.Fits(st) {
				continue
			}
			if err := x.move(id, version); err != nil {
				return err
			}
			out.n++
		}
		return nil
	})
	if err != nil {
		return movedPart{}, err
	}
	return out, nil
}
