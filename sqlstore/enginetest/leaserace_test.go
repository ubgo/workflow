package enginetest_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// Claims, renewals that come too late, settles, give-backs, cancels, operators
// and lost claim replies race on few runs from four stores. Every run ends, one
// end alone is taken, and no lease writes once a later one was handed out before
// the write began. The stores share a clock that the workers move on as they work,
// so a lease of 150 ms is over at times before its worker is done. A write that is refused is refused for its lease.
func TestLeasesRaceAndEachRunEndsOnce(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second)
		defer cancel()
		loc := e.Loc(t)
		const stores, runs = 4, 60
		clk := clock.NewFake(time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC))
		var bes [stores]backend.Backend
		for i := range bes {
			bes[i] = e.Open(t, loc, sqlstore.WithClock(clk)).Backend()
		}
		ids := make([]workflow.RunID, runs)
		for i := range ids {
			nr := planRun()
			ids[i] = nr.ID
			if _, err := bes[0].Create(ctx, nr); err != nil {
				t.Fatal(err)
			}
		}
		var mu sync.Mutex
		var claims, stale int
		newest, ends := map[workflow.RunID]string{}, map[workflow.RunID]int{}
		later := func(a, b string) bool { return len(a) > len(b) || len(a) == len(b) && a > b }
		note := func(id workflow.RunID, tok string) {
			mu.Lock()
			defer mu.Unlock()
			if later(tok, newest[id]) {
				newest[id] = tok
			}
		}
		top := func(id workflow.RunID) string { mu.Lock(); defer mu.Unlock(); return newest[id] }
		took := func(id workflow.RunID, tok, before, what string) {
			if later(before, tok) {
				t.Errorf("run %s: a %s of token %s was taken after token %s was handed out", id, what, tok, before)
			}
		}
		count := func(cs []journal.Change) {
			mu.Lock()
			defer mu.Unlock()
			for _, c := range cs {
				if c.Status.Ended() {
					ends[c.Run]++
				}
			}
		}
		// lost notes a write that was not taken.
		lost := func(what string, err error) {
			switch {
			case errors.Is(err, journal.ErrLeaseLost):
				mu.Lock()
				stale++
				mu.Unlock()
			case ctx.Err() == nil:
				t.Errorf("a %s: %v", what, err)
			}
		}
		open := func() bool { mu.Lock(); defer mu.Unlock(); return len(ends) < runs && ctx.Err() == nil }
		turn := make(chan struct{}, 1) // a worker claimed: the operator does one thing
		var wg, operator sync.WaitGroup
		for w := range 8 {
			be := bes[w%stores]
			wg.Go(func() {
				for open() {
					cs, ch, err := be.Claim(ctx, frozenClaim("w"+string(rune('0'+w)), 1+rand.IntN(4), 150*time.Millisecond))
					if err != nil {
						continue
					}
					count(ch)
					select {
					case turn <- struct{}{}:
					default: // the operator is still at the last one
					}
					if len(cs) == 0 { // all runs are leased: time goes on, or a lost reply would keep its run for good
						clk.Advance(5 * time.Millisecond)
					}
					for _, c := range cs {
						id, tok := c.Row.ID, c.Lease.Token
						note(id, tok)
						mu.Lock()
						claims++
						mu.Unlock()
						if rand.IntN(5) == 0 {
							continue // the reply was lost
						}
						for range rand.IntN(3) {
							clk.Advance(time.Duration(rand.IntN(40)) * time.Millisecond) // the work: eight workers move the clock
							before := top(id)
							if _, err := be.Renew(ctx, id, c.Lease, 150*time.Millisecond); err == nil {
								took(id, tok, before, "renewal")
							} else if !errors.Is(err, journal.ErrLeaseLost) {
								t.Error(err)
							}
						}
						before := top(id)
						err := be.Put(ctx, id, c.Lease, journal.Record{Key: "a#0", ID: "a", Kind: journal.KindRun, Status: journal.StatusDone, Attempt: 1})
						if err == nil {
							took(id, tok, before, "record")
						} else {
							lost("record", err)
						}
						set := journal.Settlement{Run: id, Status: journal.RunDone}
						if rand.IntN(3) > 0 {
							set = journal.Settlement{Run: id, Abandon: true}
						}
						before = top(id)
						ch, err := be.Settle(ctx, c.Lease, set)
						if err == nil {
							took(id, tok, before, "settle")
							count(ch)
						} else {
							lost("settle", err)
						}
					}
				}
			})
		}
		operator.Go(func() {
			for range turn {
				id := ids[rand.IntN(runs)]
				if rand.IntN(3) == 0 {
					if ch, err := bes[1].Cancel(ctx, id); err == nil {
						count(ch)
					}
				} else if l, err := bes[2].AcquireForOperator(ctx, id); err == nil {
					note(id, l.Token)
					if ch, err := bes[2].Settle(ctx, l, journal.Settlement{Run: id, Abandon: true}); err == nil {
						count(ch)
					}
				}
			}
		})
		wg.Wait()
		close(turn)
		operator.Wait()
		for _, id := range ids {
			if ends[id] != 1 {
				row, err := bes[0].Get(context.Background(), workflow.RunRef{ID: id})
				t.Errorf("run %s ended %d times: %s, %v", id, ends[id], row.Status, err)
			}
		}
		t.Logf("%d claims, %d late writes refused", claims, stale)
		if stale == 0 {
			t.Error("no write came after its lease was over: the race did not happen")
		}
	})
}
