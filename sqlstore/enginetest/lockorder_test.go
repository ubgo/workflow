package enginetest_test

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestCancelAndChildEndsTakeOneLockOrder (design 6.5, "One lock order";
// round 3 review class B): a cancel of a parent whose children end at the
// same moment locks the tree bottom-up, as each child's end does, so on
// Postgres the two never wait on each other in opposite orders. Before the
// order, the cancel held the parent and the group row (from a queued
// child it ended) and waited on a running child, while that child's end
// held the child and waited on the group row: Postgres broke the cycle by
// aborting one, and the write ran again. The test counts the database's
// deadlocks across rounds of a cancel racing twenty child ends.
func TestCancelAndChildEndsTakeOneLockOrder(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	const (
		rounds = 12
		kids   = 40
		slots  = 24
	)
	e := enginetest.Postgres(dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	loc := e.Loc(t)
	s := e.Open(t, loc)
	db := s.DB()

	var (
		gate    atomic.Pointer[chan struct{}]
		started atomic.Int64
	)
	kid := workflow.Define("lo-kid", func(ctx workflow.Ctx, i int) (int, error) {
		started.Add(1)
		<-*gate.Load()
		return i, nil
	})
	parent := workflow.Define("lo-parent", func(ctx workflow.Ctx, n int) (int, error) {
		ins := make([]int, n)
		for i := range ins {
			ins[i] = i
		}
		g, err := workflow.Spawn(ctx, "kids", kid, ins)
		if err != nil {
			return 0, err
		}
		if _, err := workflow.Wait(ctx, "all", g.Done()); err != nil {
			return 0, err
		}
		return n, nil
	})
	eng := engine.New(s.Backend(), engine.Poll(10*time.Millisecond))
	w := eng.Worker(engine.Slots(slots))
	if err := w.Register(parent, kid); err != nil {
		t.Fatal(err)
	}
	runWorker(t, ctx, w)

	deadlocks := func() int64 {
		t.Helper()
		var n int64
		if _, err := db.ExecContext(ctx, "SELECT pg_stat_clear_snapshot()"); err != nil {
			t.Fatal(err)
		}
		if err := db.QueryRowContext(ctx, "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()").Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	time.Sleep(11 * time.Second) // every backend flushed its counters (idle flush within 10s)
	before := deadlocks()

	for r := 0; r < rounds; r++ {
		g := make(chan struct{})
		gate.Store(&g)
		started.Store(0)
		h, err := parent.Start(ctx, eng, kids)
		if err != nil {
			t.Fatal(err)
		}
		for started.Load() < slots-2 { // most slots run a child; the rest of the children are queued
			if ctx.Err() != nil {
				t.Fatal("the children never started")
			}
			time.Sleep(2 * time.Millisecond)
		}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); close(g) }()
		go func() {
			defer wg.Done()
			if err := h.Cancel(ctx); err != nil {
				t.Errorf("round %d: cancel: %v", r, err)
			}
		}()
		wg.Wait()
		for {
			info, err := h.Info(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if info.Status == workflow.StatusCancelled || info.Status == workflow.StatusDone {
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("round %d: the parent is %s", r, info.Status)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	// Every child ends: cancelled, or done when its end came first.
	for {
		var live int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+runsTable(e, loc)+" WHERE flow = 'lo-kid' AND status NOT IN ('done', 'cancelled')").Scan(&live); err != nil {
			t.Fatal(err)
		}
		if live == 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("%d children never ended", live)
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(11 * time.Second)
	if got := deadlocks() - before; got != 0 {
		t.Fatalf("%d deadlocks in %d rounds of a cancel racing %d child ends: the writes do not take one lock order", got, rounds, kids)
	}
}
