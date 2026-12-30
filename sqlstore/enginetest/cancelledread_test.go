package enginetest_test

import (
	"context"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestCancelledReadsLeaveNoOldSnapshot (SQLite): reads of the store whose ctx
// ends at any moment never leave a connection behind that still reads an old
// snapshot of the file. With the driver version this module pins, a cancelled
// query did, now and then: the next pass on that connection read a run
// without the results saved since and made its calls again (TestInvariants,
// "the saved result of a#0 changed"), and writes failed with "database is
// locked (517)".
func TestCancelledReadsLeaveNoOldSnapshot(t *testing.T) {
	e := enginetest.SQLite()
	end := time.Now().Add(4 * time.Second)
	var wg sync.WaitGroup
	for range 12 {
		loc := e.Loc(t)
		s, other := e.Open(t, loc), e.Open(t, loc).Backend()
		s.DB().SetMaxOpenConns(1)
		wg.Go(func() {
			ctx, be := context.Background(), s.Backend()
			first := planRun()
			if _, err := be.Create(ctx, first); err != nil {
				t.Errorf("create: %v", err)
				return
			}
			if err := be.SetPaused(ctx, backend.PauseTarget{Flow: "paused"}, true); err != nil {
				t.Errorf("pause: %v", err)
				return
			}
			last := first.ID
			reads := []func(ctx context.Context){
				func(ctx context.Context) { _, _ = be.Now(ctx) },
				func(ctx context.Context) { _, _ = be.Paused(ctx) },
				func(ctx context.Context) { _, _ = be.Query(ctx, backend.RunQuery{}) },
				func(ctx context.Context) { _, _ = be.Get(ctx, workflow.RunRef{ID: last}) },
			}
			for i := 0; time.Now().Before(end); i++ {
				for k := range 40 {
					short, cancel := context.WithCancel(ctx)
					d := time.Duration(rand.IntN(120)) * time.Microsecond
					go func() { time.Sleep(d); cancel() }() // at some moment inside the read
					reads[k%len(reads)](short)
					cancel()
				}
				nr := planRun()
				if _, err := other.Create(ctx, nr); err != nil {
					t.Errorf("create: %v", err)
					return
				}
				if r, err := be.Get(ctx, workflow.RunRef{ID: nr.ID}); err != nil || r.Status != journal.RunQueued {
					t.Errorf("a run committed before the read is not seen after %d rounds of cancelled reads: %v", i+1, err)
					return
				}
				last = nr.ID
			}
		})
	}
	wg.Wait()
}
