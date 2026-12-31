package backendtest

import (
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var countCases = []testCase{
	{"count/a-claim-of-none-takes-none", countClaim},
	{"count/live-and-done-list-none", countLists},
	{"count/movematching-moves-none", countMoves},
	{"count/prune-deletes-none", countPrune},
	{"count/firedue-returns-none", countFireDue},
	{"count/holders-and-waiters-list-none", countLimits},
	{"count/a-query-below-0-has-none", countQueries},
}

// noCount are the counts that ask for nothing (backend.UpTo): a caller that
// counted down too far must not get everything.
var noCount = []int{0, -1, -10}

// countClaim: a claim of no runs takes none.
func countClaim(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.createRun("cn")
	for _, n := range noCount {
		if cs := f.claim("n1", n, "cn"); len(cs) != 0 {
			t.Fatalf("a claim of up to %d took %v", n, ids(cs))
		}
	}
	f.wantStatus(id, journal.RunQueued)
}

// countLists: Live and Done of no runs list none.
func countLists(t *testing.T, h Harness) {
	f := newFixture(t, h)
	ls := f.lister()
	f.done(f.claimOne("cn", f.createRun("cn")))
	f.createRun("cn")
	for _, n := range noCount {
		live, err := ls.Live(f.ctx, "cn", 1, n)
		f.noErr("live", err)
		done, err := ls.Done(f.ctx, "cn", 1, n)
		f.noErr("done", err)
		if len(live) != 0 || len(done) != 0 {
			t.Fatalf("up to %d: Live lists %v, Done lists %v; want none", n, live, done)
		}
	}
}

// countMoves: MoveMatching of no runs moves none.
func countMoves(t *testing.T, h Harness) {
	f := newFixture(t, h)
	bm := f.bulkMover()
	id := f.createRun("cn")
	for _, n := range noCount {
		if got, err := bm.MoveMatching(f.ctx, backend.MoveFilter{Flow: "cn", Pin: 1}, 2, n); err != nil || got != 0 {
			t.Fatalf("MoveMatching of up to %d moved %d runs, %v; want 0", n, got, err)
		}
		if r := f.get(id); r.Pin != 1 {
			t.Fatalf("after MoveMatching of up to %d a run is pinned to %d", n, r.Pin)
		}
	}
}

// countPrune: a Prune of no runs deletes nothing: no run, no old generation and
// no kept key.
func countPrune(t *testing.T, h Harness) {
	f := newFixture(t, h)
	p := f.pruner()
	kept := newRun("cn", "invoice-9")
	kept.KeepKey = true
	gone := f.create(kept)[0]
	f.done(f.claimOne("cn", gone))
	f.wait(10 * time.Millisecond)
	if n := f.prune(10); n != 1 {
		t.Fatalf("pruned %d runs, want the done one, whose key is kept", n)
	}
	ended := f.createRun("cn")
	f.done(f.claimOne("cn", ended))
	again := f.createRun("cn")
	f.continueAsNew(f.claimOne("cn", again))
	f.wait(10 * time.Millisecond)
	stretches := 0
	if backend.Has(f.be, backend.CapView) {
		stretches = len(f.history(again))
	}
	for _, n := range noCount {
		got, err := p.Prune(f.ctx, backend.PruneRequest{Before: f.now(), KeysBefore: f.now(), N: n})
		if err != nil || got != 0 {
			t.Fatalf("a Prune of up to %d deleted %d runs, %v; want 0", n, got, err)
		}
		if r, err := f.be.Get(f.ctx, workflow.RunRef{ID: ended}); err != nil || r.Instance == "" {
			t.Fatalf("after a Prune of up to %d the ended run reads %+v, %v", n, r, err)
		}
		if _, err := f.be.Get(f.ctx, workflow.RunRef{ID: gone}); err != nil {
			t.Fatalf("a Prune of up to %d forgot a kept key: %v", n, err)
		}
		if stretches > 0 && len(f.history(again)) != stretches {
			t.Fatalf("a Prune of up to %d deleted an old generation", n)
		}
	}
}

// countFireDue: FireDue of no schedules returns none.
func countFireDue(t *testing.T, h Harness) {
	f := newFixture(t, h)
	sc := f.scheduler()
	f.noErr("put schedule", sc.PutSchedule(f.ctx, namedSched("a", f.now().Add(-time.Second)), false))
	for _, n := range noCount {
		if got, err := sc.FireDue(f.ctx, n); err != nil || len(got) != 0 {
			t.Fatalf("FireDue of up to %d: %v, %v; want none", n, names(got), err)
		}
	}
}

// countLimits: Holders of no runs lists none, and still says how many there are.
// Waiters of no keys lists none.
func countLimits(t *testing.T, h Harness) {
	f := newFixture(t, h)
	lim := f.limiter()
	key := journal.LimitKey{Key: "a", Max: 1}
	f.holdAndPark("holds", key)
	c := f.claimOne("waits", f.createRun("waits"))
	if f.admit(c, nil, key) {
		t.Fatal("a run was admitted past a full limit")
	}
	f.giveBack(c)
	if rows, err := lim.Waiters(f.ctx, "", 1); err != nil || len(rows) != 1 {
		t.Fatalf("one waiter: %v, %v; want the refused run", rowIDs(rows), err)
	}
	for _, n := range noCount {
		rows, total, err := lim.Holders(f.ctx, "a", n)
		f.noErr("holders", err)
		if len(rows) != 0 || total != 1 {
			t.Fatalf("up to %d holders: %v of %d, want none of 1", n, rowIDs(rows), total)
		}
		rows, err = lim.Waiters(f.ctx, "", n)
		f.noErr("waiters", err)
		if len(rows) != 0 {
			t.Fatalf("up to %d waiters: %v, want none", n, rowIDs(rows))
		}
	}
}

// countQueries: a query with a Limit below 0 lists and cancels no run, and one of 0
// lists and cancels all.
func countQueries(t *testing.T, h Harness) {
	f := newFixture(t, h)
	qr := f.querier()
	made := []workflow.RunID{f.createRun("cn"), f.createRun("cn")}
	for _, n := range []int{-1, -10} {
		q := backend.RunQuery{Flow: "cn", Limit: n}
		if page, err := qr.Query(f.ctx, q); err != nil || len(page.Runs) != 0 || page.Next != "" {
			t.Fatalf("a Query with a Limit of %d: %v, next %q, %v; want none", n, rowIDs(page.Runs), page.Next, err)
		}
		if got, cs, err := qr.CancelMatching(f.ctx, q); err != nil || got != 0 || len(cs) != 0 {
			t.Fatalf("CancelMatching with a Limit of %d cancelled %d runs, %v; want 0", n, got, err)
		}
	}
	for _, id := range made {
		f.wantStatus(id, journal.RunQueued)
	}
	q := backend.RunQuery{Flow: "cn"}
	if page, err := qr.Query(f.ctx, q); err != nil || len(page.Runs) != len(made) {
		t.Fatalf("a Query with no Limit: %v, %v; want both runs", rowIDs(page.Runs), err)
	}
	if got, _, err := qr.CancelMatching(f.ctx, q); err != nil || got != len(made) {
		t.Fatalf("CancelMatching with no Limit cancelled %d runs, %v; want both", got, err)
	}
}
