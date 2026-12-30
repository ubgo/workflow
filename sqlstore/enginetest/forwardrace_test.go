package enginetest_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestForwardRace: an order (o) called a packer (p), which called two parcels
// (k). While the order gives its payment back, and the packer its paper, workers
// of other processes reset and resume the parcels and the packer, start the
// parcels again, renew, claim and cancel. A reset, a resume or a start asked for
// after the refund was saved must be refused, and nobody sees a raw error of
// the database. WFTEST_RACE_ROUNDS sets the rounds.
func TestForwardRace(t *testing.T) {
	rounds := 40
	if n, err := strconv.Atoi(os.Getenv("WFTEST_RACE_ROUNDS")); err == nil {
		rounds = n
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		var bs []*sqlstore.Backend
		for range 5 {
			bs = append(bs, e.Open(t, loc).Backend())
		}
		req := engine.ClaimRequest{Node: "n", Max: 10, Lease: time.Minute, Flows: map[string]engine.ServedFlow{"a": {Versions: []engine.ServedVersion{{Version: 1, ContinueFrom: 1}}}}}
		var allowed, refused, after atomic.Int64
		if e.Name == "postgres" { // one lock order (design 6.5)
			db := bs[0].Store().DB()
			time.Sleep(statsLag)
			before := countDeadlocks(t, ctx, db)
			defer func() {
				time.Sleep(statsLag)
				if n := countDeadlocks(t, ctx, db) - before; n > 0 {
					t.Errorf("%d deadlocks: the writes do not take one lock order", n)
				}
			}()
		}
		for round := range rounds {
			name := func(s string) workflow.RunID { return workflow.RunID(fmt.Sprintf("%s%04d", s, round)) }
			lease, inst := map[workflow.RunID]journal.Lease{}, map[workflow.RunID]string{}
			claim := func() {
				t.Helper()
				got, _, err := bs[0].Claim(ctx, req)
				if err != nil {
					t.Fatal(err)
				}
				for _, c := range got {
					lease[c.Row.ID], inst[c.Row.ID] = c.Lease, c.Begun.Instance
				}
			}
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
			}
			call := func(id workflow.RunID, r journal.Record) journal.Record {
				r.Attempt, r.Started, r.Action = 1, time.Now(), r.ID
				r.Key = r.ID + "#0"
				if r.Kind == journal.KindDo {
					r.Status, r.Definite, r.Keyed, r.Request = journal.StatusDone, true, true, fmt.Sprintf("%s/%s", inst[id], r.ID)
				} else {
					r.Status = journal.StatusRunning
				}
				return r
			}
			kids := func(b *sqlstore.Backend, up workflow.RunID, ids ...workflow.RunID) ([]engine.Created, error) {
				var runs []engine.NewRun
				for i, id := range ids {
					identity := fmt.Sprintf("%s/sub/%d", inst[up], i)
					runs = append(runs, engine.NewRun{ID: id, Instance: "i" + string(id), Flow: "a", Version: 1, Input: []byte(`1`), InputFP: "1", Codec: "json", Key: identity, LibraryKey: true, MadeBy: up, ParentLease: lease[up],
						Parent: &journal.Parent{Run: up, Identity: identity, Index: i, Size: len(ids), Detached: true, Address: journal.Address{Instance: inst[up], Attempt: 1, Key: "sub#0"}.String()}})
				}
				return b.Create(ctx, runs...)
			}
			o, p, k, k2 := name("o"), name("p"), name("k"), name("l")
			_, err := bs[0].Create(ctx, engine.NewRun{ID: o, Instance: "i" + string(o), Flow: "a", Version: 1, Input: []byte(`1`), InputFP: "1", Codec: "json"})
			must(err)
			claim()
			must(bs[0].Put(ctx, o, lease[o], call(o, journal.Record{ID: "charge", Kind: journal.KindDo})))
			must(bs[0].Put(ctx, o, lease[o], call(o, journal.Record{ID: "sub", Kind: journal.KindSpawn, Detached: true})))
			_, err = kids(bs[0], o, p, name("q"))
			must(err)
			claim()
			must(bs[0].Put(ctx, p, lease[p], call(p, journal.Record{ID: "paper", Kind: journal.KindDo})))
			must(bs[0].Put(ctx, p, lease[p], call(p, journal.Record{ID: "sub", Kind: journal.KindSpawn, Detached: true})))
			_, err = kids(bs[0], p, k, k2)
			must(err)
			claim()
			for _, id := range []workflow.RunID{k, k2} {
				ship := call(id, journal.Record{ID: "ship", Kind: journal.KindDo})
				ship.Status, ship.Definite = journal.StatusFailed, false
				must(bs[0].Put(ctx, id, lease[id], ship))
				_, err = bs[0].Settle(ctx, lease[id], journal.Settlement{Run: id, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no van"}})
				must(err)
			}
			var given atomic.Bool // the refund is saved
			judge := func(what string, before bool, err error) {
				switch {
				case err == nil && before:
					after.Add(1)
					t.Errorf("round %d: %s was asked for after the refund was saved, and was let through", round, what)
				case err == nil:
					allowed.Add(1)
				case errors.As(err, new(*journal.ForwardError)):
					refused.Add(1)
				case errors.Is(err, journal.ErrMisuse), errors.Is(err, journal.ErrLeaseLost), errors.Is(err, workflow.ErrRunEnded):
				default:
					t.Errorf("round %d: %s: %v", round, what, err)
				}
			}
			var wg sync.WaitGroup
			run := func(n int, fn func(b *sqlstore.Backend)) {
				wg.Add(1)
				go func() { defer wg.Done(); fn(bs[n]) }()
			}
			reset := func(b *sqlstore.Backend, id workflow.RunID) {
				for range 6 {
					l, err := b.AcquireForOperator(ctx, id)
					if err != nil {
						judge("hold "+string(id), false, err)
						continue
					}
					before := given.Load()
					_, err = b.Reset(ctx, id, l, journal.ResetRequest{From: journal.FromStart})
					judge("reset of "+string(id), before, err)
					if err != nil {
						_, _ = b.Settle(ctx, l, journal.Settlement{Run: id, Abandon: true})
					}
				}
			}
			run(0, func(b *sqlstore.Backend) {
				time.Sleep(time.Duration(round%8) * 4 * time.Millisecond)
				r := call(o, journal.Record{ID: "refund", Kind: journal.KindDo})
				r.Compensates = "charge#0"
				if err := b.Put(ctx, o, lease[o], r); err != nil {
					t.Errorf("round %d: the refund: %v", round, err)
				}
				given.Store(true)
				if _, err := b.Settle(ctx, lease[o], journal.Settlement{Run: o, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "given up"}}); err != nil {
					t.Errorf("round %d: the order's end: %v", round, err)
				}
			})
			run(1, func(b *sqlstore.Backend) { reset(b, k) })
			run(2, func(b *sqlstore.Backend) { reset(b, k) })
			run(3, func(b *sqlstore.Backend) {
				for range 6 {
					before := given.Load()
					_, err := b.Resume(ctx, k2)
					judge("resume", before, err)
				}
			})
			run(4, func(b *sqlstore.Backend) {
				for range 3 {
					_, err := kids(b, p, k, k2) // the packer's pass asks for its parcels again
					judge("start", false, err)  // asking for a parcel that is there already is no new one
				}
				_, err := b.Settle(ctx, lease[p], journal.Settlement{Run: p, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "torn"}})
				judge("the packer's end", false, err)
				reset(b, p)
			})
			wg.Wait()
			if t.Failed() {
				return
			}
			_, err = bs[0].Cancel(ctx, o)
			judge("cancel", false, err)
			claim() // drain
		}
		t.Logf("%d let through, %d refused by the rule, %d wrongly let through", allowed.Load(), refused.Load(), after.Load())
	})
}
