package enginetest_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// heldRun is a transaction beside the store that has locked the row of one run.
type heldRun struct {
	t   *testing.T
	r   *rig
	tx  *sql.Tx
	pid int
}

func holdRun(t *testing.T, r *rig, id workflow.RunID) heldRun {
	t.Helper()
	return holdWhere(t, r, "runs", "id", string(id))
}

// holdWhere locks the rows of a table whose column has the value, in a transaction of its own.
func holdWhere(t *testing.T, r *rig, table, column, value string) heldRun {
	t.Helper()
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	h := heldRun{t: t, r: r, tx: tx}
	if _, err := tx.ExecContext(r.ctx, "SELECT 1 FROM "+r.e.Table(r.loc, table)+" WHERE "+column+" = $1 FOR UPDATE", value); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(r.ctx, "SELECT pg_backend_pid()").Scan(&h.pid); err != nil {
		t.Fatal(err)
	}
	return h
}

// waiter waits until a transaction waits for that of pid, and answers its own.
func (h heldRun) waiter(what string, pid int) (by int) {
	h.t.Helper()
	until(h.t, h.r.ctx, what, func() bool {
		q := "SELECT pid FROM pg_stat_activity WHERE $1::int = ANY(pg_blocking_pids(pid)) LIMIT 1"
		return h.r.s.DB().QueryRowContext(h.r.ctx, q, pid).Scan(&by) == nil
	})
	return by
}

// free fails when another transaction has locked the row of a run.
func (h heldRun) free(what string, id workflow.RunID) {
	h.t.Helper()
	tx, err := h.r.s.DB().BeginTx(h.r.ctx, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(h.r.ctx, "SELECT 1 FROM "+h.r.e.Table(h.r.loc, "runs")+" WHERE id = $1 FOR UPDATE NOWAIT", string(id)); err != nil {
		h.t.Errorf("%s: %v", what, err)
	}
}

// parentAndKid makes a parent that waits for its one child, which waits too. They have
// one status, and the parent has the lower id, so it comes first in an index.
func parentAndKid(t *testing.T, r *rig) (parent, kid workflow.RunID) {
	t.Helper()
	p := planRun()
	low, high := p.ID, planRun().ID // ids are random
	if low > high {
		low, high = high, low
	}
	p.ID = low
	r.add(p)
	c := claimID(t, r.ctx, r.be, p.ID)[p.ID]
	putChildCall(t, r.ctx, r.be, c, "kid#0", journal.KindCall)
	k := childRun(c, "kid#0", "kid-"+string(p.ID), 0, 0)
	k.ID = high
	r.add(k)
	r.settle(c, journal.Settlement{Status: journal.RunWaiting})
	r.settle(claimID(t, r.ctx, r.be, k.ID)[k.ID], journal.Settlement{Status: journal.RunWaiting})
	return p.ID, k.ID
}

// TestWritesOfManyRunsLockTheDeepestFirst (Postgres): a write over many runs locks a
// child before its parent, as the end of the child does. Here another transaction holds
// the child's row. While the write waits for it, it must not have the parent's row, or
// the two could wait for each other. The parent has the lower id.
// A pause comes to the child's row in no order, and holds no other by then.
func TestWritesOfManyRunsLockTheDeepestFirst(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	for what, write := range map[string]func(ctx context.Context, r *rig) error{
		"a pause of the flow": func(ctx context.Context, r *rig) error {
			return r.be.SetPaused(ctx, backend.PauseTarget{Flow: "plan"}, true)
		},
		"MoveMatching": func(ctx context.Context, r *rig) error {
			_, err := r.be.MoveMatching(ctx, backend.MoveFilter{Flow: "plan", Pin: 1}, 2, 10)
			return err
		},
		"CancelMatching": func(ctx context.Context, r *rig) error {
			_, _, err := r.be.CancelMatching(ctx, backend.RunQuery{Flow: "plan", Limit: 10})
			return err
		},
	} {
		t.Run(what, func(t *testing.T) {
			r := newRig(t, limited(t, time.Minute), e, nil)
			parent, kid := parentAndKid(t, &r)
			held := holdRun(t, &r, kid)
			done := make(chan error, 1)
			go func() { done <- write(r.ctx, &r) }()
			held.waiter("the write to wait for the child's row", held.pid)
			held.free("the parent's row, while the write waits for the child's", parent)
			if err := held.tx.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestAStartOfAChildLocksNoRowBeforeThePause (Postgres): the app has started a run in the
// default queue and not committed it, and a pause of that queue waits for the app. The
// start of a child in the queue waits for the pause, and must not have its parent's row
// by then, which the app may want next.
func TestAStartOfAChildLocksNoRowBeforeThePause(t *testing.T) {
	r := newRig(t, limited(t, time.Minute), enginetest.PostgresOnly(t), nil)
	p := planRun()
	r.add(p)
	c := claimID(t, r.ctx, r.be, p.ID)[p.ID]
	putChildCall(t, r.ctx, r.be, c, "kid#0", journal.KindCall)

	held := holdRun(t, &r, "") // no row, but the pause lock of a start
	if _, err := r.be.StartTx(r.ctx, held.tx, planRun()); err != nil {
		t.Fatal(err)
	}
	paused, started := make(chan error, 1), make(chan error, 1)
	go func() { paused <- r.be.SetPaused(r.ctx, backend.PauseTarget{}, true) }()
	pause := held.waiter("the pause to wait for the open start", held.pid)
	go func() {
		_, err := r.be.Create(r.ctx, childRun(c, "kid#0", "late", 0, 0))
		started <- err
	}()
	held.waiter("the start to wait for the pause", pause)
	held.free("the parent's row, while the start of its child waits for the pause", p.ID)
	if err := held.tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := <-paused; err != nil {
		t.Fatal(err)
	}
	if err := <-started; err != nil {
		t.Fatal(err)
	}
}
