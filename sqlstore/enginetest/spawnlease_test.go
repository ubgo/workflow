package enginetest_test

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// On a slow database the start of a group takes longer than the lease. A write of
// children holds the parent's row on Postgres, and a renewal waits for it: the
// pass renews between two writes, and starts every child without losing its lease.
func TestAGroupStartsLongerThanALease(t *testing.T) {
	const lease, n = 6 * time.Second, 2500
	each(t, func(t *testing.T, e enginetest.Engine) {
		loc := e.Loc(t)
		healthy := e.Open(t, loc)
		perChild := 2 * time.Millisecond
		if e.Name != "postgres" { // it is the faster one
			perChild = 3 * time.Millisecond
		}
		dsn := loc + "?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)"
		if e.Name == "postgres" {
			dsn = os.Getenv(enginetest.EnvPostgres)
		}
		slow := faults{every: func(q string) {
			if strings.HasPrefix(q, "INSERT INTO ") && strings.Contains(q, "runs ") { // a new run
				<-time.After(perChild)
			}
		}}
		var mu sync.Mutex
		var once sync.Once
		settled := make(chan struct{})
		var left []journal.PassLeft // how the parent's passes ended
		eng := engine.New(openFaulty(t, e, healthy, dsn, loc, &slow).Backend(), engine.Lease(lease), engine.Poll(20*time.Millisecond), engine.GiveBackDelay(time.Millisecond),
			engine.Observe(func(o journal.Observed) {
				if o.Flow == "fan" && o.Left != "" {
					mu.Lock()
					left = append(left, o.Left)
					mu.Unlock()
					if o.Left == journal.PassSettled {
						once.Do(func() { close(settled) })
					}
				}
			}))
		child := workflow.Define("kid", func(_ workflow.Ctx, i int) (int, error) { return i, nil })
		parent := workflow.Define("fan", func(ctx workflow.Ctx, n int) (int, error) {
			in := make([]int, n)
			for i := range in {
				in[i] = i
			}
			g, err := workflow.Spawn(ctx, "kids", child, in, workflow.CountsOnly())
			if err != nil {
				return 0, err
			}
			all, err := workflow.Wait(ctx, "all", g.Done())
			return all.Succeeded, err
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		w := eng.Worker()
		if err := w.Register(parent); err != nil {
			t.Fatal(err)
		}
		wctx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- w.Start(wctx) }()
		defer func() { stop(); <-done }()
		if _, err := parent.Start(ctx, eng, n); err != nil {
			t.Fatal(err)
		}
		// No worker runs the children: the parent's pass that made them all settles.
		select {
		case <-settled:
		case <-ctx.Done():
			mu.Lock()
			defer mu.Unlock()
			t.Fatalf("no pass of the parent made its group; they ended: %v", left)
		}
		var kids int
		if err := healthy.DB().QueryRowContext(ctx, "SELECT count(*) FROM "+runsTable(e, loc)+" WHERE flow = 'kid'").Scan(&kids); err != nil || kids != n {
			t.Errorf("the group has %d of %d children, %v", kids, n, err)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, l := range left {
			if l != journal.PassSettled {
				t.Errorf("a pass of the parent ended as %q; all: %v", l, left)
			}
		}
	})
}
