package enginetest_test

import (
	"sync"
	"testing"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestIdleClaimsShareTheDueRuns: nine workers with one free slot each look at
// the same moment, and nine runs are due. Each gets one: a claim locks no more
// runs than it takes, and looks past the ones the others have.
func TestIdleClaimsShareTheDueRuns(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		const workers, rounds = 9, 12
		ctx, loc := t.Context(), e.Loc(t)
		var bes []backend.Backend
		for range workers {
			be := e.Open(t, loc).Backend()
			if _, _, err := be.Claim(ctx, planClaim(0)); err != nil { // its first connection
				t.Fatal(err)
			}
			bes = append(bes, be)
		}
		for round := range rounds {
			for i := range workers {
				nr := planRun()
				nr.Priority = i % 2
				if _, err := bes[0].Create(ctx, nr); err != nil {
					t.Fatal(err)
				}
			}
			var wg sync.WaitGroup
			got := make([]int, workers)
			gate := make(chan struct{})
			for i, be := range bes {
				wg.Go(func() {
					<-gate
					cs, _, err := be.Claim(ctx, planClaim(1))
					if err != nil {
						t.Error(err)
					}
					got[i] = len(cs)
				})
			}
			close(gate)
			wg.Wait()
			for i, n := range got {
				if n != 1 {
					t.Fatalf("round %d: worker %d claimed %d runs beside %d due ones, want 1", round, i, n, workers)
				}
			}
		}
	})
}
