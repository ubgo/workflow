package enginetest_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// busyFamily: top (running) calls mid (running), which spawned two items: a
// failed, b runs. side is another live child of top.
type busyFamily struct {
	top, mid, a, b backend.Claimed
	side           workflow.RunID
}

// TestABusyTopIsLockedAlone (Postgres): the run at the top changes while a run two
// below is reset, so the reset must run again with the top locked. It waits for none
// of the top's other children. That it did run again is seen by
// TestTheSecondTryTakesOneLockOrder.
func TestABusyTopIsLockedAlone(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	f := r.busyFamily()
	defer holdRow(t, r.s.DB(), r.loc+"runs", f.side)()
	ctx, cancel := context.WithTimeout(r.ctx, 15*time.Second)
	defer cancel()
	letGo, done := r.resetUnder(ctx, f)
	defer letGo()
	letGo()
	if err := <-done; err != nil {
		t.Fatalf("the reset waited for a child of the top it only asks about: %v", err)
	}
}

// TestTheSecondTryTakesOneLockOrder (Postgres): as above, and while
// the reset runs again the other item ends, or the parent's pass does: that try
// too takes the parent's group rows, then the parent, then the top.
func TestTheSecondTryTakesOneLockOrder(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	before := enginetest.Deadlocks()
	for _, who := range []string{"the item", "the parent"} {
		r := newDeadRig(t, e)
		f := r.busyFamily()
		letGo, done := r.resetUnder(r.ctx, f)
		var over atomic.Bool
		var wg sync.WaitGroup
		got, open := make(chan struct{}), make(chan struct{})
		last := sync.OnceFunc(func() { close(open) })
		defer last()   // also when a wait below fails the test
		wg.Go(func() { // next in line for the group row, and keeps it until the end below waits too
			free := r.holdRows("groups", f.mid.Row.ID)
			close(got)
			<-open
			free()
		})
		r.blocked(2)
		end := func(c backend.Claimed, s journal.Settlement) {
			s.Run = c.Row.ID
			if _, err := r.be.Settle(r.ctx, c.Lease, s); err != nil {
				t.Errorf("the end of %s: %v", who, err)
			}
			over.Store(true)
		}
		if who == "the item" {
			wg.Go(func() { end(f.b, doneSettle) })
			r.blocked(3)
			letGo()
			<-got // else the two that waited already pass for the end and the reset
		} else {
			letGo()
			<-got
			r.blocked(1) // the reset, in its second try
			wg.Go(func() {
				end(f.mid, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}})
			})
		}
		until(t, r.ctx, "the end to be over, or to wait beside the reset", func() bool { return over.Load() || r.waiting() == 2 })
		last()
		<-done // it may find that the parent took the end meanwhile
		wg.Wait()
	}
	if n := enginetest.Deadlocks() - before; n != 0 {
		t.Fatalf("%d deadlocks", n)
	}
}
