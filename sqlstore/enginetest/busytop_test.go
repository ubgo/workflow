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

func (r *deadRig) busyFamily() (f busyFamily) {
	r.t.Helper()
	f.top = r.running(nil)
	child := func(call string) workflow.RunID {
		putChildCall(r.t, r.ctx, r.be, f.top, call, journal.KindCall)
		nr := childRun(f.top, call, string(f.top.Row.ID)+call, 0, 0)
		if _, err := r.be.Create(r.ctx, nr); err != nil {
			r.t.Fatal(err)
		}
		return nr.ID
	}
	f.mid = r.take(child("mid#0"))[0]
	got := r.take(r.spawn(f.mid, "many#0", 2, nil)...)
	f.a, f.b = got[0], got[1]
	if _, err := r.be.Settle(r.ctx, f.a.Lease, journal.Settlement{Run: f.a.Row.ID, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "down"}}); err != nil {
		r.t.Fatal(err)
	}
	f.side = child("side#0")
	return f
}

// resetUnder begins a reset of item a that stops where it takes a's end back, after it
// read the top; the top saves a call meanwhile, so the reset must run again once
// it is let go.
func (r *deadRig) resetUnder(ctx context.Context, f busyFamily) (letGo func(), done chan error) {
	r.t.Helper()
	lease, err := r.be.AcquireForOperator(r.ctx, f.a.Row.ID)
	if err != nil {
		r.t.Fatal(err)
	}
	letGo = r.holdRows("group_ends", f.mid.Row.ID)
	done = make(chan error, 1)
	go func() {
		_, err := r.be.Reset(ctx, f.a.Row.ID, lease, journal.ResetRequest{From: journal.FromBody})
		done <- err
	}()
	r.blocked(1)
	if err := r.be.Put(r.ctx, f.top.Row.ID, f.top.Lease, journal.Record{Key: "more#0", ID: "more", Kind: journal.KindDo, Action: "x", Status: journal.StatusDone, Attempt: 1}); err != nil {
		r.t.Fatal(err)
	}
	return letGo, done
}

// holdRows holds a parent's rows in one of the group tables.
func (r *deadRig) holdRows(table string, parent workflow.RunID) (release func()) {
	r.t.Helper()
	tx, err := r.s.DB().BeginTx(context.Background(), nil)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := tx.Exec("SELECT 1 FROM "+r.loc+table+" WHERE parent = $1 FOR UPDATE", string(parent)); err != nil {
		r.t.Error(err)
	}
	return sync.OnceFunc(func() { _ = tx.Rollback() })
}

// TestABusyTopIsLockedAlone (Postgres; design 6.5): the run at the top changes
// while a run two below is reset. The reset runs again with the top locked, and
// still waits for none of the top's other children.
func TestABusyTopIsLockedAlone(t *testing.T) {
	r := newDeadRig(t, pgOnly(t))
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

// TestTheSecondTryTakesOneLockOrder (Postgres; design 6.5): as above, and while
// the reset runs again the other item ends, or the parent's pass does: that try
// too takes the parent's group rows, then the parent, then the top.
func TestTheSecondTryTakesOneLockOrder(t *testing.T) {
	e := pgOnly(t)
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
