package enginetest_test

import (
	"context"
	"database/sql"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// holdKeys locks the rows of every limit key in a transaction of its own until the
// answer is called.
func holdKeys(t *testing.T, ctx context.Context, db *sql.DB, loc string) (letGo func()) {
	t.Helper()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "SELECT key_hash FROM "+loc+"limits ORDER BY key_hash FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	return func() { _ = tx.Rollback() }
}

// TestAdmitsThatSwapKeysMeetNoDeadlock (Postgres): two runs each hold the limit key the
// other goes on under. Each admission takes one key and gives the other back, and no two
// of them wait for each other. In every second round both begin while the rows of the
// keys are held, so they meet for sure.
func TestAdmitsThatSwapKeysMeetNoDeadlock(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	loc := e.Loc(t)
	s := e.Open(t, loc)
	be := s.Backend()
	a, b := planRun(), planRun()
	if _, err := be.Create(ctx, a, b); err != nil {
		t.Fatal(err)
	}
	got := claimID(t, ctx, be, a.ID, b.ID)
	runs := []backend.Claimed{got[a.ID], got[b.ID]}
	keys := []string{"north", "south"}
	before := enginetest.Deadlocks()
	for round := range 100 {
		letGo := func() {}
		if round%2 == 1 { // the first round made the rows
			letGo = holdKeys(t, ctx, s.DB(), loc)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		var over atomic.Int64
		for i, c := range runs {
			wg.Go(func() {
				<-start
				ask := backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: []journal.LimitKey{{Key: keys[(round+i)%2], Max: 5}}}
				if ok, _, err := be.Admit(ctx, ask); err != nil || !ok {
					t.Errorf("round %d: run %d was not let in: %v", round, i, err)
				}
				over.Add(1)
			})
		}
		close(start)
		if round%2 == 1 {
			until(t, ctx, "both admissions to wait for the rows of the keys", func() bool {
				n, err := lockWaits(ctx, s.DB(), loc)
				return err == nil && n+int(over.Load()) >= len(runs)
			})
		}
		letGo()
		wg.Wait()
		if t.Failed() {
			return
		}
	}
	if n := enginetest.Deadlocks() - before; n != 0 {
		t.Fatalf("%d deadlocks in 100 rounds of two runs that swap their keys", n)
	}
}
