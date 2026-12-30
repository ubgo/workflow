package enginetest_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// countDeadlocks is the database's count of deadlocks, those of every other
// test at work on it too. A session reports its own at most every ten seconds
// while idle, so the callers wait before they read it (statsLag). For a new test
// use enginetest.Deadlocks, which needs no wait.
func countDeadlocks(t *testing.T, ctx context.Context, db *sql.DB) (n int64) {
	t.Helper()
	if err := db.QueryRowContext(ctx, "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

const statsLag = 11 * time.Second

// oldTree is a child whose parent asks for it again by another call, with
// what the first call's attempt left running below it: ten children of a
// group, and one below a child that has ended.
type oldTree struct {
	parent engine.Claimed
	key    string // the child's
	child  workflow.RunID
	live   []engine.Claimed // the runs still working
}

func claimID(t *testing.T, ctx context.Context, be *sqlstore.Backend, ids ...workflow.RunID) map[workflow.RunID]engine.Claimed {
	t.Helper()
	cs, _, err := be.Claim(ctx, planClaim(100))
	if err != nil {
		t.Fatal(err)
	}
	out := map[workflow.RunID]engine.Claimed{}
	for _, c := range cs {
		out[c.Row.ID] = c
	}
	for _, id := range ids {
		if _, ok := out[id]; !ok {
			t.Fatalf("run %s was not claimed", id)
		}
	}
	return out
}

func childRun(c engine.Claimed, call, key string, size, index int) engine.NewRun {
	nr := planRun()
	nr.Key, nr.LibraryKey, nr.ParentLease, nr.MadeBy = key, true, c.Lease, c.Row.ID
	nr.Parent = &journal.Parent{Run: c.Row.ID, Size: size, Index: index, Identity: key,
		Address: journal.Address{Instance: c.Begun.Instance, Attempt: c.Begun.Attempt, Key: call}.String()}
	return nr
}

func putChildCall(t *testing.T, ctx context.Context, be *sqlstore.Backend, c engine.Claimed, call string, kind journal.Kind) {
	t.Helper()
	if err := be.Put(ctx, c.Row.ID, c.Lease, journal.Record{Key: call, ID: journal.SignalName(call), Kind: kind, Action: "plan",
		Status: journal.StatusWaiting, Attempt: c.Begun.Attempt}); err != nil {
		t.Fatal(err)
	}
}

func newOldTree(t *testing.T, ctx context.Context, be *sqlstore.Backend) oldTree {
	t.Helper()
	create := func(runs ...engine.NewRun) {
		t.Helper()
		if _, err := be.Create(ctx, runs...); err != nil {
			t.Fatal(err)
		}
	}
	settle := func(c engine.Claimed, s journal.Settlement) {
		t.Helper()
		s.Run = c.Row.ID
		if _, err := be.Settle(ctx, c.Lease, s); err != nil {
			t.Fatal(err)
		}
	}
	p := planRun()
	create(p)
	o := oldTree{parent: claimID(t, ctx, be, p.ID)[p.ID], key: "kid/" + string(p.ID)}
	putChildCall(t, ctx, be, o.parent, "pay#0", journal.KindCall)
	kid := childRun(o.parent, "pay#0", o.key, 0, 0)
	create(kid)
	o.child = kid.ID
	c := claimID(t, ctx, be, kid.ID)[kid.ID]
	putChildCall(t, ctx, be, c, "many#0", journal.KindSpawn)
	putChildCall(t, ctx, be, c, "one#0", journal.KindCall)
	mid := childRun(c, "one#0", o.key+"/mid", 0, 0)
	runs := []engine.NewRun{mid}
	for i := range 10 {
		runs = append(runs, childRun(c, "many#0", o.key+"/"+strconv.Itoa(i), 10, i))
	}
	create(runs...)
	got := claimID(t, ctx, be, mid.ID)
	putChildCall(t, ctx, be, got[mid.ID], "deep#0", journal.KindCall)
	deep := childRun(got[mid.ID], "deep#0", o.key+"/deep", 0, 0)
	deep.Parent.Detached = true // it runs on when mid ends
	create(deep)
	settle(got[mid.ID], doneSettle)
	delete(got, mid.ID)
	got[deep.ID] = claimID(t, ctx, be, deep.ID)[deep.ID]
	settle(c, journal.Settlement{Status: journal.RunWaiting})
	for _, x := range got {
		o.live = append(o.live, x)
	}
	if len(o.live) != 11 {
		t.Fatalf("%d runs work below the child, want 11", len(o.live))
	}
	return o
}

// TestChildStartsTakeOneLockOrder (Postgres; design 6.2.3, 6.5, "One lock
// order"): a parent asks for a child again while the runs its old attempt
// left below it end. The start, refused or not, cancels them, so it locks
// them bottom-up before the parent, as each end below goes up, and no write is
// aborted for a deadlock. Every start
// comes to its answer.
func TestChildStartsTakeOneLockOrder(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	e := enginetest.Postgres(dsn)
	s := e.Open(t, e.Loc(t))
	be := s.Backend()
	const rounds = 24
	before := enginetest.Deadlocks()
	for r := range rounds {
		refused := r%2 == 0
		o := newOldTree(t, ctx, be)
		putChildCall(t, ctx, be, o.parent, "again#0", journal.KindCall)
		ask := func() engine.Created {
			nr := childRun(o.parent, "again#0", o.key, 0, 0)
			if refused {
				nr.Refused = &journal.SavedError{Msg: "not today"}
			}
			cs, err := be.Create(ctx, nr)
			if err != nil {
				t.Errorf("round %d: the start: %v", r, err)
				return engine.Created{}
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
		close(start)
		wg.Wait()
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
}

// TestResetTakesOneLockOrder (Postgres; design 4.7, 6.5): an operator resets a
// parent, whose plan reads its 20 ended children, while each child is reset by
// itself, which takes its end back from the parent. The parent's reset locks the
// children it asks about before the parent, as they lock, and no write is
// aborted for a deadlock.
func TestResetTakesOneLockOrder(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	e := enginetest.Postgres(dsn)
	s := e.Open(t, e.Loc(t))
	be := s.Backend()
	const rounds, kids = 16, 20
	settle := func(c engine.Claimed, s journal.Settlement) {
		t.Helper()
		s.Run = c.Row.ID
		if _, err := be.Settle(ctx, c.Lease, s); err != nil {
			t.Fatal(err)
		}
	}
	before := enginetest.Deadlocks()
	for r := range rounds {
		p := planRun()
		if _, err := be.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
		pc := claimID(t, ctx, be, p.ID)[p.ID]
		putChildCall(t, ctx, be, pc, "many#0", journal.KindSpawn)
		var runs []engine.NewRun
		var ids []workflow.RunID
		for i := range kids {
			nr := childRun(pc, "many#0", string(p.ID)+"/"+strconv.Itoa(i), kids, i)
			runs, ids = append(runs, nr), append(ids, nr.ID)
		}
		if _, err := be.Create(ctx, runs...); err != nil {
			t.Fatal(err)
		}
		got := claimID(t, ctx, be, ids...)
		for _, id := range ids {
			settle(got[id], doneSettle) // done: a failed one counts as live, and is locked for that
		}
		settle(pc, journal.Settlement{Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}})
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
		close(start)
		wg.Wait()
		if _, _, err := be.CancelMatching(ctx, engine.RunQuery{Flow: "plan"}); err != nil {
			t.Fatal(err)
		}
		if t.Failed() {
			return
		}
	}
	if got := enginetest.Deadlocks() - before; got != 0 {
		t.Fatalf("%d deadlocks in %d rounds of a reset racing the resets of its children: the writes do not take one lock order", got, rounds)
	}
}

// TestADeadlockIsCounted (Postgres): two transactions take two runs in opposite
// orders. Postgres aborts one, and enginetest.Deadlocks, which every test of the
// lock order reads, says so as soon as both are over.
func TestADeadlockIsCounted(t *testing.T) {
	r := newDeadRig(t, pgOnly(t))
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
