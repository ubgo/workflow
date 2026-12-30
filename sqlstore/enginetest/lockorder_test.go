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

// TestCancelAndChildEndsTakeOneLockOrder (design 6.5, "One lock order"): a cancel of a parent whose children end at the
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

	before := enginetest.Deadlocks()

	for r := 0; r < rounds; r++ {
		g := make(chan struct{})
		gate.Store(&g)
		started.Store(0)
		h, err := parent.Start(ctx, eng, kids)
		if err != nil {
			t.Fatal(err)
		}
		// most slots run a child; the rest of the children are queued
		until(t, ctx, "the children to start", func() bool { return started.Load() >= slots-2 })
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
		until(t, ctx, "the parent to end", func() bool {
			info, err := h.Info(ctx)
			return err == nil && (info.Status == workflow.StatusCancelled || info.Status == workflow.StatusDone)
		})
	}
	until(t, ctx, "every child to end: cancelled, or done when its end came first", func() bool {
		var live int
		err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+runsTable(e, loc)+" WHERE flow = 'lo-kid' AND status NOT IN ('done', 'cancelled')").Scan(&live)
		return err == nil && live == 0
	})
	if got := enginetest.Deadlocks() - before; got != 0 {
		t.Fatalf("%d deadlocks in %d rounds of a cancel racing %d child ends: the writes do not take one lock order", got, rounds, kids)
	}
}
