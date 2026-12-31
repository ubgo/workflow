package enginetest_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestADamagedParentRunsNoChildAgain: a child's body is done, and its parent's row
// cannot be read, so no Settle of the child can be saved. Once its lease ends, a claim
// does not hand the child out: its body would run again, and its end fail again.
func TestADamagedParentRunsNoChildAgain(t *testing.T) {
	for name, damaged := range map[string]bool{"setting: a healthy parent": false, "a damaged parent": true} {
		t.Run(name, func(t *testing.T) {
			enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				loc := e.Loc(t)
				clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
				s := e.Open(t, loc, sqlstore.WithClock(clk))
				be := s.Backend()
				parent, kid := startFamily(t, ctx, be)
				if damaged {
					if _, err := s.DB().ExecContext(ctx, "UPDATE "+e.Table(loc, "runs")+" SET state = "+ph(e, 1)+" WHERE id = "+ph(e, 2), []byte("not json"), string(parent)); err != nil {
						t.Fatal(err)
					}
				}
				_, err := be.Settle(ctx, kid.Lease, journal.Settlement{Run: kid.Row.ID, Status: journal.RunDone, Output: []byte("1"), Now: clk.Now()})
				if damaged != (err != nil) {
					t.Fatalf("setting: the settle of the child answers %v; its parent is damaged: %v", err, damaged)
				}
				if !damaged {
					return
				}
				for range 3 {
					clk.Advance(2 * time.Minute) // past the lease of a minute
					cs, _, err := be.Claim(ctx, planClaim(10))
					if err != nil {
						t.Fatal(err)
					}
					for _, c := range cs {
						if c.Row.ID == kid.Row.ID {
							t.Fatal("the claim hands out a child whose end cannot be saved: its body runs again")
						}
					}
				}
			})
		})
	}
}
