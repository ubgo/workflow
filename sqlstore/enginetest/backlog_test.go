package enginetest_test

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestABacklogHidesNoOtherKey: account a has a long line of runs under a limit
// of one, and account b one run behind them. A worker with one free slot gets
// to b's run after a few claims, however long the line is: a refusal sets
// aside the other runs of the full key (design 6.8), up to 1,000 at a time.
// Under WFTEST_MEASURE the line is 100,000 long.
func TestABacklogHidesNoOtherKey(t *testing.T) {
	n := 3_000
	if os.Getenv(envMeasure) != "" {
		n = 100_000
	}
	accounts := func(a string) []journal.LimitKey { return []journal.LimitKey{{Key: "account:" + a, Max: 1}} }
	for _, c := range []struct {
		name  string
		keys  func(a string) []journal.LimitKey
		setUp func(t *testing.T, ctx context.Context, be backend.Backend, first backend.Claimed)
	}{
		{"one key", accounts, nil},
		{"two keys", func(a string) []journal.LimitKey {
			return append(accounts(a), journal.LimitKey{Key: "all", Max: 5})
		}, nil},
		{"the slot is held between two tries", accounts, func(t *testing.T, ctx context.Context, be backend.Backend, first backend.Claimed) { // a job's retry
			if _, err := be.Settle(ctx, first.Lease, journal.Settlement{Run: first.Row.ID, Status: journal.RunQueued, DueAt: time.Now().Add(time.Hour)}); err != nil {
				t.Fatal(err)
			}
		}},
		{"beside a paused queue", accounts, func(t *testing.T, ctx context.Context, be backend.Backend, _ backend.Claimed) {
			for range 50 {
				nr := queuedRun("backlog", "sha256")
				nr.Queue = "shut"
				if _, err := be.Create(ctx, nr); err != nil {
					t.Fatal(err)
				}
			}
			if err := be.(backend.Pauser).SetPaused(ctx, backend.PauseTarget{Queue: "shut"}, true); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
				defer cancel()
				be := e.Open(t, e.Loc(t)).Backend()
				start := func(a string, n int) (last workflow.RunID) {
					for ; n > 0; n -= 1_000 {
						nrs := make([]backend.NewRun, min(n, 1_000))
						for i := range nrs {
							nrs[i] = queuedRun("backlog", "sha256")
							nrs[i].Limits = c.keys(a)
							last = nrs[i].ID
						}
						if _, err := be.Create(ctx, nrs...); err != nil {
							t.Fatal(err)
						}
					}
					return last
				}
				turn := func(b workflow.RunID) (cl backend.Claimed, ok bool) { // a claim of one run, and its admission
					req := claimOf("backlog", 1)
					req.Lease = time.Hour // the long line takes minutes to write
					cs, _, err := be.Claim(ctx, req)
					if err != nil || len(cs) != 1 {
						t.Fatalf("claimed %d runs (%v), want 1", len(cs), err)
					}
					a := "a"
					if cs[0].Row.ID == b {
						a = "b"
					}
					if ok, _, err = be.Admit(ctx, backend.Admission{Run: cs[0].Row.ID, Lease: cs[0].Lease, Keys: c.keys(a)}); err != nil {
						t.Fatal(err)
					}
					return cs[0], ok
				}
				start("a", 1)
				first, ok := turn("")
				if !ok {
					t.Fatal("the first run of a was refused")
				}
				if c.setUp != nil {
					c.setUp(t, ctx, be, first)
				}
				start("a", n)
				b := start("b", 1)
				began, most := time.Now(), n/1_000+2
				for claims := 1; ; claims++ {
					cl, ok := turn(b)
					if cl.Row.ID == b && ok {
						t.Logf("%d waiting: b's run began at claim %d, after %s", n, claims, time.Since(began).Round(time.Millisecond))
						return
					}
					if claims == most || ok {
						t.Fatalf("%d waiting: after %d claims b's run has not begun (admitted %v)", n, claims, ok)
					}
				}
			})
		})
	}
}

// TestTwoRefusalsAtOnceMakeNoCircle (design 6.8): two runs hold a slot each,
// and at the same moment each asks for the other's besides its own. Whichever
// is refused second gives back what it holds, so one of them runs, and then
// the other.
func TestTwoRefusalsAtOnceMakeNoCircle(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, loc := t.Context(), e.Loc(t)
		bes := []*sqlstore.Backend{e.Open(t, loc).Backend(), e.Open(t, loc).Backend()}
		key := func(k string) journal.LimitKey { return journal.LimitKey{Key: k, Max: 1} }
		both := []journal.LimitKey{key("machine"), key("operator")}
		for round := range 30 {
			claim := func() []backend.Claimed {
				cs, _, err := bes[0].Claim(ctx, planClaim(10))
				if err != nil {
					t.Fatal(err)
				}
				return cs
			}
			own := map[workflow.RunID][]journal.LimitKey{}
			for i := range both {
				nr := planRun()
				own[nr.ID] = both[i : i+1]
				if _, err := bes[0].Create(ctx, nr); err != nil {
					t.Fatal(err)
				}
			}
			for _, c := range claim() {
				if ok, _, err := bes[0].Admit(ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: own[c.Row.ID]}); err != nil || !ok {
					t.Fatalf("round %d: the first admission: %v, %v", round, ok, err)
				}
				if _, err := bes[0].Settle(ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunQueued}); err != nil {
					t.Fatal(err)
				}
			}
			ended := 0
			for turn := 0; ended < 2; turn++ {
				if turn == 10 {
					t.Fatalf("round %d: %d of 2 runs ended: they wait for each other", round, ended)
				}
				cs := claim()
				oks := make([]bool, len(cs))
				var wg sync.WaitGroup
				gate := make(chan struct{})
				for i, c := range cs {
					wg.Go(func() {
						<-gate
						var err error
						if oks[i], _, err = bes[i%2].Admit(ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: both}); err != nil {
							t.Error(err)
						}
					})
				}
				close(gate)
				wg.Wait()
				for i, c := range cs {
					if !oks[i] {
						continue
					}
					if _, err := bes[0].Settle(ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunDone}); err != nil {
						t.Fatal(err)
					}
					ended++
				}
			}
		}
	})
}
