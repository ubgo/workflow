package sqlstore

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Move implements backend.Mover.
func (b *Backend) Move(ctx context.Context, id workflow.RunID, version int) error {
	return b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error { return x.move(id, version) })
}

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

// unended are the first n runs of a pin that did not end, by id, after one.
// Each status is one range of an index read in its order. Asked for all at once,
// or with status = ?, the order is the id's alone, and Postgres may walk the
// primary key for it, past every run of other flows. All are one statement, so a
// run that goes from one status to another is in one of them.
func (x *sqlTx) unended(flow string, pin int, cond, after string, n int) ([]journal.RunID, error) {
	var parts []string
	var args []any
	for i, st := range unended {
		parts = append(parts, `SELECT id FROM (
			SELECT id
			FROM {runs}
			WHERE status >= ? AND status <= ? AND flow = ? AND pin = ? AND pruned = 0`+cond+` AND id > ?
			ORDER BY status, flow, pin, id
			LIMIT ?) s`+strconv.Itoa(i))
		args = append(args, st, st, flow, pin, after, n)
	}
	q := strings.Join(parts, `
		UNION ALL
		`) + `
		ORDER BY id
		LIMIT ?`
	return queryAll(x, scanOne[journal.RunID], q, append(args, n)...)
}

// MoveMatching implements backend.BulkMover: up to n runs, by id, in one
// transaction.
func (b *Backend) MoveMatching(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
	if n <= 0 {
		return 0, nil
	}
	moved := 0
	noCalls := ""
	if f.NoRecords {
		noCalls = " AND calls = 0"
	}
	err := b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		moved = 0
		// A run that changed since it was read is passed over, so read past it.
		after := ""
		for moved < n {
			ids, err := x.unended(f.Flow, f.Pin, noCalls, after, n-moved)
			if err != nil {
				return err
			}
			if len(ids) == 0 {
				return nil
			}
			for _, id := range ids {
				after = string(id)
				if moved == n {
					break
				}
				st, err := x.Run(id)
				if err != nil {
					return err
				}
				if st == nil || st.Pin != f.Pin || st.Status.Ended() || f.NoRecords && len(st.Calls) > 0 {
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
	return moved, err
}
