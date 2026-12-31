package enginetest_test

import (
	"database/sql"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// waiting is how many statements on the rig's tables wait for a lock.
func (r *deadRig) waiting() (n int) {
	r.t.Helper()
	n, err := lockWaits(r.ctx, r.s.DB(), r.loc)
	if err != nil {
		r.t.Fatal(err)
	}
	return n
}

// blocked waits until n statements on the rig's tables wait for a lock.
func (r *deadRig) blocked(n int) {
	r.t.Helper()
	for end := time.Now().Add(20 * time.Second); ; { // the question is a round trip: nothing else lies between two
		got := r.waiting()
		if got == n {
			return
		}
		if time.Now().After(end) {
			r.t.Fatalf("%d statements wait for a lock, want %d", got, n)
		}
	}
}

// free fails the test when a transaction holds one of the runs.
func (r *deadRig) free(what string, ids ...workflow.RunID) {
	r.t.Helper()
	for _, id := range ids {
		if _, err := r.s.DB().ExecContext(r.ctx, "SELECT id FROM "+r.loc+"runs WHERE id = $1 FOR UPDATE NOWAIT", string(id)); err != nil {
			r.t.Errorf("%s holds run %s while it waits for a deeper one: %v", what, id, err)
		}
	}
}

// TestCancelMatchingLocksItsPageInOneWalk (Postgres; design 6.5): the runs of one
// page are of any depth, in the order of their ids. While the deepest is in
// other hands, the cancel holds none above it, whichever comes first.
func TestCancelMatchingLocksItsPageInOneWalk(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	top := r.running(nil)
	ids := r.spawn(top, "m#0", 2, nil)
	deep := r.spawn(r.take(ids[1])[0], "m#0", 1, func(k *backend.NewRun) { k.ID = "zz-" + k.ID })[0]
	release := holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", deep)
	var wg sync.WaitGroup
	wg.Go(func() {
		if _, _, err := r.be.CancelMatching(r.ctx, backend.RunQuery{}); err != nil {
			t.Error(err)
		}
	})
	r.blocked(1)
	r.free("the cancel", top.Row.ID, ids[0], ids[1])
	release()
	wg.Wait()
	if s := r.status(deep); s != journal.RunCancelled {
		t.Fatalf("the deepest run is %s, want cancelled", s)
	}
}

// TestCancelMatchingLocksParentsInTheWalk (Postgres; design 6.5): the runs it ends
// have parents of any depth, which it does not end. While the deeper parent is in
// other hands, the cancel does not hold the other.
func TestCancelMatchingLocksParentsInTheWalk(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	top := r.running(nil)
	r.called(top, "c#0", "mid")
	mid := childRun(top, "c#0", "mid", 0, 0)
	if _, err := r.be.Create(r.ctx, mid); err != nil {
		t.Fatal(err)
	}
	r.spawn(r.take(mid.ID)[0], "m#0", 1, nil)
	r.spawn(top, "m#0", 1, func(k *backend.NewRun) { k.ID = "00-" + k.ID }) // of the shallow parent, and the page's first
	release := holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", mid.ID)
	var wg sync.WaitGroup
	wg.Go(func() {
		if n, _, err := r.be.CancelMatching(r.ctx, backend.RunQuery{Flow: "kids"}); err != nil || n != 2 {
			t.Errorf("the cancel: %d runs, %v; want 2", n, err)
		}
	})
	r.blocked(1)
	r.free("the cancel", top.Row.ID)
	release()
	wg.Wait()
}

// TestARetryLocksInOneWalk (Postgres; design 6.5): a start changes the old child
// it read without a lock, so it runs again and locks that one too. The same call
// names a child with a run below it, deeper than the old one: while that run is
// in other hands, the second try holds neither.
func TestARetryLocksInOneWalk(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	x := r.replace(func(backend.Claimed) {})
	key := x.key + "2"
	r.called(x.parent, "two#0", key)
	two := childRun(x.parent, "two#0", key, 0, 0)
	if _, err := r.be.Create(r.ctx, two); err != nil {
		t.Fatal(err)
	}
	deep := r.spawn(r.take(two.ID)[0], "m#0", 1, nil)[0]

	db := e.Open(t, r.loc).DB()
	release := holdRow(t, db, r.loc+"runs", x.parent.Row.ID)
	var wg sync.WaitGroup
	wg.Go(func() {
		anew := childRun(x.parent, "pay#0", journal.WithDecline(x.key, 1), 0, 0)
		anew.Parent.Identity = x.key
		cs, err := r.be.Create(r.ctx, childRun(x.parent, "two#0", key, 0, 0), anew)
		if err != nil || !cs[1].Stopping {
			t.Errorf("the start: %+v, %v; want the new child to wait", cs, err)
		}
	})
	r.blocked(1) // the first try, at the parent, with the deep run locked
	var tx *sql.Tx
	next := make(chan error, 1)
	go func() {
		var err error
		if tx, err = db.BeginTx(r.ctx, nil); err == nil {
			_, err = tx.ExecContext(r.ctx, "SELECT id FROM "+r.loc+"runs WHERE id = $1 FOR UPDATE", string(deep))
		}
		next <- err
	}()
	r.blocked(2)
	release()
	if err := <-next; err != nil { // the first try is over
		t.Fatal(err)
	}
	r.blocked(1)
	r.free("the second try", x.old.Row.ID, two.ID, x.parent.Row.ID)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

// TestAnEndThatGoesDownLocksTheChildrenFirst (Postgres; design 6.5): an end that
// cancels the run's children finds out that it has some with the run locked, and
// lets go of it before it locks them. While a child is in other hands, the end
// does not hold the run.
func TestAnEndThatGoesDownLocksTheChildrenFirst(t *testing.T) {
	e := pgOnly(t)
	for _, status := range []journal.RunStatus{journal.RunDone, journal.RunCancelled} {
		r := newDeadRig(t, e)
		top := r.running(nil)
		kid := r.spawn(top, "m#0", 1, nil)[0]
		release := holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", kid)
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := r.be.Settle(r.ctx, top.Lease, journal.Settlement{Run: top.Row.ID, Status: status}); err != nil {
				t.Errorf("the end %s: %v", status, err)
			}
		})
		r.blocked(1)
		r.free("the end", top.Row.ID)
		release()
		wg.Wait()
	}
}

// TestAnEndInTheAppsTransactionLocksTheChildrenFirst (Postgres): a settlement in
// the app's own transaction cannot be run again, so it locks the live children
// of the run before the run itself, whether or not another write holds one.
func TestAnEndInTheAppsTransactionLocksTheChildrenFirst(t *testing.T) {
	e := pgOnly(t)
	r := newDeadRig(t, e)
	top := r.running(nil)
	kid := r.spawn(top, "m#0", 1, nil)[0]
	release := holdRow(t, e.Open(t, r.loc).DB(), r.loc+"runs", kid)
	tx, err := r.s.DB().BeginTx(r.ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var wg sync.WaitGroup
	wg.Go(func() {
		if _, err := r.s.Backend().SettleTx(r.ctx, tx, top.Lease, journal.Settlement{Run: top.Row.ID, Status: journal.RunDone}); err != nil {
			t.Errorf("the end: %v", err)
		}
	})
	r.blocked(1)
	r.free("the end", top.Row.ID)
	release()
	wg.Wait()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}
