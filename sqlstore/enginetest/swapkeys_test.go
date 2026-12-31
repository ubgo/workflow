package enginetest_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAdmitsThatSwapKeysMeetNoDeadlock (Postgres): two runs each hold the limit key the
// other goes on under. Each admission takes one key and gives the other back, and no two
// of them wait for each other.
func TestAdmitsThatSwapKeysMeetNoDeadlock(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	be := e.Open(t, e.Loc(t)).Backend()
	a, b := planRun(), planRun()
	if _, err := be.Create(ctx, a, b); err != nil {
		t.Fatal(err)
	}
	got := claimID(t, ctx, be, a.ID, b.ID)
	runs := []backend.Claimed{got[a.ID], got[b.ID]}
	keys := []string{"north", "south"}
	before := enginetest.Deadlocks()
	for round := range 100 {
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i, c := range runs {
			wg.Go(func() {
				<-start
				ask := backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: []journal.LimitKey{{Key: keys[(round+i)%2], Max: 5}}}
				if ok, _, err := be.Admit(ctx, ask); err != nil || !ok {
					t.Errorf("round %d: run %d was not let in: %v", round, i, err)
				}
			})
		}
		close(start)
		wg.Wait()
		if t.Failed() {
			return
		}
	}
	if n := enginetest.Deadlocks() - before; n != 0 {
		t.Fatalf("%d deadlocks in 100 rounds of two runs that swap their keys", n)
	}
}
