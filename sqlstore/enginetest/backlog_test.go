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

// accountRuns are runs of accounts under limits, beside which one worker with one
// free slot takes its turns.
type accountRuns struct {
	t    *testing.T
	ctx  context.Context
	be   *sqlstore.Backend
	keys func(account string) []journal.LimitKey
}

// start makes n runs of an account, and returns the last one's ID.
func (r *accountRuns) start(account string, n int) (last workflow.RunID) {
	r.t.Helper()
	for ; n > 0; n -= 1_000 {
		runs := make([]backend.NewRun, min(n, 1_000))
		for i := range runs {
			runs[i] = queuedRun("backlog", "sha256")
			runs[i].Limits = r.keys(account)
			last = runs[i].ID
		}
		if _, err := r.be.Create(r.ctx, runs...); err != nil {
			r.t.Fatal(err)
		}
	}
	return last
}

// turn is a claim of one run, and its admission. ofB is the run of account b.
func (r *accountRuns) turn(ofB workflow.RunID) (c backend.Claimed, admitted bool) {
	r.t.Helper()
	req := claimOf("backlog", 1)
	req.Lease = time.Hour // the long line takes minutes to write
	cs, _, err := r.be.Claim(r.ctx, req)
	if err != nil || len(cs) != 1 {
		r.t.Fatalf("claimed %d runs (%v), want 1", len(cs), err)
	}
	account := "a"
	if cs[0].Row.ID == ofB {
		account = "b"
	}
	admitted, _, err = r.be.Admit(r.ctx, backend.Admission{Run: cs[0].Row.ID, Lease: cs[0].Lease, Keys: r.keys(account)})
	if err != nil {
		r.t.Fatal(err)
	}
	return cs[0], admitted
}

// turnsUntil takes turns until ofB is admitted, which must be within most of
// them and before any other run is.
func (r *accountRuns) turnsUntil(ofB workflow.RunID, waiting, most int) {
	r.t.Helper()
	began := time.Now()
	for claims := 1; ; claims++ {
		c, admitted := r.turn(ofB)
		if c.Row.ID == ofB && admitted {
			r.t.Logf("%d waiting: b's run began at claim %d, after %s", waiting, claims, time.Since(began).Round(time.Millisecond))
			return
		}
		if claims == most || admitted {
			r.t.Fatalf("%d waiting: after %d claims b's run has not begun (admitted %v)", waiting, claims, admitted)
		}
	}
}

// retryLater puts the run that holds the slot back for an hour, as a job's retry
// does. It keeps the slot.
func (r *accountRuns) retryLater(holder backend.Claimed) {
	r.t.Helper()
	again := journal.Settlement{Run: holder.Row.ID, Status: journal.RunQueued, DueAt: time.Now().Add(time.Hour)}
	if _, err := r.be.Settle(r.ctx, holder.Lease, again); err != nil {
		r.t.Fatal(err)
	}
}

// pausedQueue makes 50 runs of a queue, and pauses it.
func (r *accountRuns) pausedQueue(backend.Claimed) {
	r.t.Helper()
	for range 50 {
		nr := queuedRun("backlog", "sha256")
		nr.Queue = "shut"
		if _, err := r.be.Create(r.ctx, nr); err != nil {
			r.t.Fatal(err)
		}
	}
	if err := r.be.SetPaused(r.ctx, backend.PauseTarget{Queue: "shut"}, true); err != nil {
		r.t.Fatal(err)
	}
}

// TestABacklogHidesNoOtherKey: account a has a long line of runs under a limit
// of one, and account b one run behind them. A worker with one free slot gets
// to b's run after a few claims, however long the line is: a refusal sets
// aside the other runs of the full key, up to 1,000 at a time.
// Under WFTEST_MEASURE the line is 100,000 long.
func TestABacklogHidesNoOtherKey(t *testing.T) {
	n := 3_000
	if os.Getenv(envMeasure) != "" {
		n = 100_000
	}
	oneKey := func(account string) []journal.LimitKey {
		return []journal.LimitKey{{Key: "account:" + account, Max: 1}}
	}
	twoKeys := func(account string) []journal.LimitKey {
		return append(oneKey(account), journal.LimitKey{Key: "all", Max: 5})
	}
	for _, c := range []struct {
		name  string
		keys  func(account string) []journal.LimitKey
		setUp func(r *accountRuns, holder backend.Claimed)
	}{
		{"one key", oneKey, nil},
		{"two keys", twoKeys, nil},
		{"the slot is held between two tries", oneKey, (*accountRuns).retryLater},
		{"beside a paused queue", oneKey, (*accountRuns).pausedQueue},
	} {
		t.Run(c.name, func(t *testing.T) {
			enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
				defer cancel()
				r := &accountRuns{t: t, ctx: ctx, be: e.Open(t, e.Loc(t)).Backend(), keys: c.keys}
				r.start("a", 1)
				holder, admitted := r.turn("")
				if !admitted {
					t.Fatal("the first run of a was refused")
				}
				if c.setUp != nil {
					c.setUp(r, holder)
				}
				r.start("a", n)
				ofB := r.start("b", 1)
				r.turnsUntil(ofB, n, n/1_000+2)
			})
		})
	}
}

// twoOverTwo are two runs that hold a key each and ask for the other's besides,
// through two stores of one database.
type twoOverTwo struct {
	t      *testing.T
	ctx    context.Context
	stores []*sqlstore.Backend
	both   []journal.LimitKey
	round  int
}

func (r *twoOverTwo) claim() []backend.Claimed {
	r.t.Helper()
	cs, _, err := r.stores[0].Claim(r.ctx, planClaim(10))
	if err != nil {
		r.t.Fatal(err)
	}
	return cs
}

// holdOneEach makes the two runs. Each is admitted under its own key, and queued
// again with it.
func (r *twoOverTwo) holdOneEach() {
	r.t.Helper()
	be := r.stores[0]
	own := map[workflow.RunID][]journal.LimitKey{}
	for i := range r.both {
		nr := planRun()
		own[nr.ID] = r.both[i : i+1]
		if _, err := be.Create(r.ctx, nr); err != nil {
			r.t.Fatal(err)
		}
	}
	for _, c := range r.claim() {
		ok, _, err := be.Admit(r.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: own[c.Row.ID]})
		if err != nil || !ok {
			r.t.Fatalf("round %d: the first admission: %v, %v", r.round, ok, err)
		}
		if _, err := be.Settle(r.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunQueued}); err != nil {
			r.t.Fatal(err)
		}
	}
}

// askAtOnce asks for both keys for each claimed run at the same moment, and
// returns those that were admitted.
func (r *twoOverTwo) askAtOnce(cs []backend.Claimed) (admitted []backend.Claimed) {
	oks := make([]bool, len(cs))
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for i, c := range cs {
		wg.Go(func() {
			<-gate
			var err error
			oks[i], _, err = r.stores[i%2].Admit(r.ctx, backend.Admission{Run: c.Row.ID, Lease: c.Lease, Keys: r.both})
			if err != nil {
				r.t.Error(err)
			}
		})
	}
	close(gate)
	wg.Wait()
	for i, c := range cs {
		if oks[i] {
			admitted = append(admitted, c)
		}
	}
	return admitted
}

// runBoth takes turns until both runs were admitted and ended. The first turn has both
// of them, or no two would be asked for at once.
func (r *twoOverTwo) runBoth() {
	r.t.Helper()
	ended := 0
	for turn := 0; ended < 2; turn++ {
		if turn == 10 {
			r.t.Fatalf("round %d: %d of 2 runs ended: they wait for each other", r.round, ended)
		}
		cs := r.claim()
		if turn == 0 && len(cs) != 2 {
			r.t.Fatalf("round %d: %d runs were claimed in the first turn, want both", r.round, len(cs))
		}
		for _, c := range r.askAtOnce(cs) {
			if _, err := r.stores[0].Settle(r.ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunDone}); err != nil {
				r.t.Fatal(err)
			}
			ended++
		}
	}
}

// TestTwoRefusalsAtOnceMakeNoCircle: two runs hold a slot each,
// and at the same moment each asks for the other's besides its own. Whichever
// is refused second gives back what it holds, so one of them runs, and then
// the other.
func TestTwoRefusalsAtOnceMakeNoCircle(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		loc := e.Loc(t)
		r := &twoOverTwo{
			t:      t,
			ctx:    t.Context(),
			stores: []*sqlstore.Backend{e.Open(t, loc).Backend(), e.Open(t, loc).Backend()},
			both:   []journal.LimitKey{{Key: "machine", Max: 1}, {Key: "operator", Max: 1}},
		}
		for r.round = range 30 {
			r.holdOneEach()
			r.runBoth()
		}
	})
}
