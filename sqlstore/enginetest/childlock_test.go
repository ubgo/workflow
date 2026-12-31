package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// oldTree is a child whose parent asks for it again by another call, with
// what the first call's attempt left running below it: ten children of a
// group, and one below a child that has ended.
type oldTree struct {
	*rig
	parent backend.Claimed
	key    string // the child's
	child  workflow.RunID
	live   []backend.Claimed // the runs still working
}

func newOldTree(r *rig) oldTree {
	r.t.Helper()
	// begun claims all that is due; the runs of ids must be among it.
	begun := func(ids ...workflow.RunID) map[workflow.RunID]backend.Claimed {
		r.t.Helper()
		return claimID(r.t, r.ctx, r.be, ids...)
	}
	calls := func(c backend.Claimed, call string, kind journal.Kind) {
		r.t.Helper()
		putChildCall(r.t, r.ctx, r.be, c, call, kind)
	}
	p := planRun()
	r.add(p)
	o := oldTree{rig: r, parent: begun(p.ID)[p.ID], key: "kid/" + string(p.ID)}
	calls(o.parent, "pay#0", journal.KindCall)
	kid := childRun(o.parent, "pay#0", o.key, 0, 0)
	r.add(kid)
	o.child = kid.ID
	c := begun(kid.ID)[kid.ID]
	calls(c, "many#0", journal.KindSpawn)
	calls(c, "one#0", journal.KindCall)
	mid := childRun(c, "one#0", o.key+"/mid", 0, 0)
	runs := []backend.NewRun{mid}
	for i := range 10 {
		runs = append(runs, childRun(c, "many#0", o.key+"/"+strconv.Itoa(i), 10, i))
	}
	r.add(runs...)
	got := begun(mid.ID)
	calls(got[mid.ID], "deep#0", journal.KindCall)
	deep := childRun(got[mid.ID], "deep#0", o.key+"/deep", 0, 0)
	deep.Parent.Detached = true // it runs on when mid ends
	r.add(deep)
	r.finish(got[mid.ID])
	delete(got, mid.ID)
	got[deep.ID] = begun(deep.ID)[deep.ID]
	r.settle(c, journal.Settlement{Status: journal.RunWaiting})
	for _, x := range got {
		o.live = append(o.live, x)
	}
	if len(o.live) != 11 {
		r.t.Fatalf("%d runs work below the child, want 11", len(o.live))
	}
	return o
}

// watchWaits looks for statements on the tables of loc that wait for a lock, on
// Postgres. The answer ends the watch, and says whether there was one: writes that
// never met prove nothing about the order of their locks.
func watchWaits(ctx context.Context, db *sql.DB, loc string) (met func() bool) {
	ctx, stop := context.WithCancel(ctx)
	saw := make(chan bool, 1)
	go func() {
		for ctx.Err() == nil { // the question is a round trip: nothing else lies between two
			if n, err := lockWaits(ctx, db, loc); err == nil && n > 0 {
				saw <- true
				return
			}
		}
		saw <- false
	}()
	return func() bool { stop(); return <-saw }
}

// TestChildStartsTakeOneLockOrder (Postgres): a parent asks for a child again while
// the runs its old attempt left below it end. The start, refused or not, cancels
// them, so it locks them bottom-up before the parent, as each end below goes up, and
// no write is aborted for a deadlock. Every start comes to its answer.
func TestChildStartsTakeOneLockOrder(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	e := enginetest.Postgres(dsn)
	store := newRig(t, ctx, e, nil)
	be := store.be
	const rounds = 24
	watch, met := e.Open(t, store.loc).DB(), 0
	before := enginetest.Deadlocks()
	for r := range rounds {
		refused := r%2 == 0
		o := newOldTree(&store)
		putChildCall(t, ctx, be, o.parent, "again#0", journal.KindCall)
		ask := func() backend.Created {
			nr := childRun(o.parent, "again#0", o.key, 0, 0)
			if refused {
				nr.Refused = &journal.SavedError{Msg: "not today"}
			}
			cs, err := be.Create(ctx, nr)
			if err != nil {
				t.Errorf("round %d: the start: %v", r, err)
				return backend.Created{}
			}
			return cs[0]
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, c := range o.live {
			wg.Go(func() {
				<-start
				done := doneSettle
				done.Run = c.Row.ID
				if _, err := be.Settle(ctx, c.Lease, done); err != nil {
					t.Errorf("round %d: an end below: %v", r, err)
				}
			})
		}
		wg.Go(func() { <-start; ask() })
		waited := watchWaits(ctx, watch, store.loc)
		close(start)
		wg.Wait()
		if waited() {
			met++
		}
		if t.Failed() {
			return
		}
		got := ask() // nothing below works any more
		want := journal.RunQueued
		if refused { // an attempt that failed before a body ran
			want = journal.RunFailed
		}
		if got.Status != want || got.ID != o.child {
			t.Fatalf("round %d, refused %v: the start asked again answers %+v, want run %s %s", r, refused, got, o.child, want)
		}
		if row, err := be.Get(ctx, workflow.RunRef{ID: o.child}); err != nil || row.Status != want {
			t.Fatalf("round %d, refused %v: the child is %s (%v), want %s", r, refused, row.Status, err, want)
		}
		if !refused { // leaves nothing due for the next round
			if _, err := be.Cancel(ctx, o.child); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := enginetest.Deadlocks() - before; got != 0 {
		t.Fatalf("%d deadlocks in %d rounds of a child start racing the ends below the child: the writes do not take one lock order", got, rounds)
	}
	if met == 0 {
		t.Errorf("no write waited for another in %d rounds: the race did not happen", rounds)
	}
}

// TestResetTakesOneLockOrder (Postgres): an operator resets a
// parent, whose plan reads its 20 ended children, while each child is reset by
// itself, which takes its end back from the parent. The parent's reset reads the
// children it asks about without a lock, and no write is aborted for a deadlock.
func TestResetTakesOneLockOrder(t *testing.T) {
	dsn := enginetest.PostgresDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	e := enginetest.Postgres(dsn)
	store := newRig(t, ctx, e, nil)
	be := store.be
	const rounds, kids = 16, 20
	watch, met := e.Open(t, store.loc).DB(), 0
	before := enginetest.Deadlocks()
	for r := range rounds {
		p := planRun()
		store.add(p)
		pc := claimID(t, ctx, be, p.ID)[p.ID]
		putChildCall(t, ctx, be, pc, "many#0", journal.KindSpawn)
		var runs []backend.NewRun
		var ids []workflow.RunID
		for i := range kids {
			nr := childRun(pc, "many#0", string(p.ID)+"/"+strconv.Itoa(i), kids, i)
			runs, ids = append(runs, nr), append(ids, nr.ID)
		}
		store.add(runs...)
		got := claimID(t, ctx, be, ids...)
		for _, id := range ids {
			store.finish(got[id]) // done: a failed one counts as live, and is locked for that
		}
		store.settle(pc, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
		var resets []func() error
		for _, id := range append(ids, p.ID) {
			lease, err := be.AcquireForOperator(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			from := journal.FromBody
			if id == p.ID {
				from = journal.FromStart
			}
			resets = append(resets, func() error {
				_, err := be.Reset(ctx, id, lease, journal.ResetRequest{From: from, Now: time.Now()})
				if id != p.ID && (errors.Is(err, journal.ErrMisuse) || errors.Is(err, journal.ErrRunEnded) || errors.Is(err, journal.ErrLeaseLost)) {
					return nil // whose end the parent took, or that the parent's reset cancelled: refused, after both were locked
				}
				return err
			})
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, reset := range resets {
			wg.Go(func() {
				<-start
				if err := reset(); err != nil {
					t.Errorf("round %d: %v", r, err)
				}
			})
		}
		waited := watchWaits(ctx, watch, store.loc)
		close(start)
		wg.Wait()
		if waited() {
			met++
		}
		if _, _, err := be.CancelMatching(ctx, backend.RunQuery{Flow: "plan"}); err != nil {
			t.Fatal(err)
		}
		if t.Failed() {
			return
		}
	}
	if got := enginetest.Deadlocks() - before; got != 0 {
		t.Fatalf("%d deadlocks in %d rounds of a reset racing the resets of its children: the writes do not take one lock order", got, rounds)
	}
	if met == 0 {
		t.Errorf("no write waited for another in %d rounds: the race did not happen", rounds)
	}
}

// TestADeadlockIsCounted (Postgres): two transactions take two runs in opposite
// orders. Postgres aborts one, and enginetest.Deadlocks, which every test of the
// lock order reads, says so as soon as both are over.
func TestADeadlockIsCounted(t *testing.T) {
	r := newDeadRig(t, enginetest.PostgresOnly(t))
	ids := [2]workflow.RunID{r.running(nil).Row.ID, r.running(nil).Row.ID}
	before := enginetest.Deadlocks()
	var held, over sync.WaitGroup
	held.Add(len(ids))
	for i := range ids {
		tx, err := r.s.DB().BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		over.Go(func() {
			lock := "SELECT id FROM " + r.loc + "runs WHERE id = $1 FOR UPDATE"
			_, err := tx.ExecContext(r.ctx, lock, string(ids[i]))
			held.Done()
			if err != nil {
				t.Error(err)
			}
			held.Wait()
			_, _ = tx.ExecContext(r.ctx, lock, string(ids[1-i])) // one of the two is refused
			_ = tx.Rollback()
		})
	}
	over.Wait()
	if n := enginetest.Deadlocks() - before; n != 1 {
		t.Fatalf("%d deadlocks counted, want 1", n)
	}
}
