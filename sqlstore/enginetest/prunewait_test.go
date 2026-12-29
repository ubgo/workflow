package enginetest_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

var pwKid = workflow.Define("pw-kid", func(ctx workflow.Ctx, i int) (int, error) { return i, nil })

var pwParent = workflow.Define("pw-parent", func(ctx workflow.Ctx, i int) (int, error) {
	if _, err := workflow.Call(ctx, "kid", pwKid, i); err != nil {
		return 0, err
	}
	return i, workflow.Sleep(ctx, "long", time.Hour) // stays live
})

// TestPruneMarksChildrenOfLiveParentsOnce: a final child whose parent is
// live is not pruned, and Prune marks it so its scan never reads it again;
// when the parent ends, the mark is cleared and the child is pruned (6.9;
// M3 final review, I3: every prune read every such child again). With
// WFTEST_MEASURE set, a prune beside 100,000 marked children is timed.
func TestPruneMarksChildrenOfLiveParentsOnce(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		be := s.Backend()
		table := runsTable(e, loc)
		eng := engine.New(be, engine.Poll(20*time.Millisecond), engine.Node("pw"))
		startWorker(t, ctx, eng, pwParent, pwKid)
		p, err := pwParent.Start(ctx, eng, 5)
		if err != nil {
			t.Fatal(err)
		}
		var kid string
		until(t, ctx, "the child to end and the parent to wait", func() bool {
			_ = s.DB().QueryRowContext(ctx, "SELECT id FROM "+table+" WHERE flow = 'pw-kid' AND status = 'done'").Scan(&kid)
			row, err := eng.Get(ctx, p.Ref())
			return kid != "" && err == nil && row.Status == journal.RunWaiting
		})
		later := time.Now().Add(time.Hour)
		if n, err := be.Prune(ctx, engine.PruneRequest{Before: later, N: 10}); err != nil || n != 0 {
			t.Fatalf("prune beside a live parent took %d runs (%v), want none", n, err)
		}
		marked := func() int {
			var c int
			if err := s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE prune_wait IS NOT NULL").Scan(&c); err != nil {
				t.Fatal(err)
			}
			return c
		}
		if got := marked(); got != 1 {
			t.Fatalf("%d runs marked to wait for their parent, want the child", got)
		}
		if os.Getenv(envMeasure) != "" {
			n := scaleN()
			cloneRun(t, s, table, kid, n)
			if _, err := s.DB().ExecContext(ctx, "UPDATE "+table+" SET prune_wait = 9223372036854775807 WHERE flow = 'pw-kid'"); err != nil {
				t.Fatal(err)
			}
			const k = 10
			var total time.Duration
			for range k {
				began := time.Now()
				if got, err := be.Prune(ctx, engine.PruneRequest{Before: later, N: 1}); err != nil || got != 0 {
					t.Fatalf("prune: %d, %v", got, err)
				}
				total += time.Since(began)
			}
			t.Logf("one prune beside %d children of a live parent: %s", n+1, (total / k).Round(time.Microsecond))
			if _, err := s.DB().ExecContext(ctx, "DELETE FROM "+table+" WHERE flow = 'pw-kid' AND id <> "+ph(e, 1), kid); err != nil {
				t.Fatal(err)
			}
		}
		if err := eng.Cancel(ctx, p.Ref()); err != nil {
			t.Fatal(err)
		}
		until(t, ctx, "the parent to end", func() bool {
			row, err := eng.Get(ctx, p.Ref())
			return err == nil && row.Status == journal.RunCancelled
		})
		if got := marked(); got != 0 {
			t.Fatalf("%d runs still marked after the parent ended, want none", got)
		}
		if n, err := be.Prune(ctx, engine.PruneRequest{Before: later, N: 10}); err != nil || n != 2 {
			t.Fatalf("prune after the parent ended took %d runs (%v), want the parent and the child", n, err)
		}
	})
}
