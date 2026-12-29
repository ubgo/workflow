package enginetest_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// pruneRig is a backend on a fake clock with a helper that runs one keyed
// run of flow "pr" to done.
type pruneRig struct {
	t   *testing.T
	ctx context.Context
	clk *clock.Fake
	s   *sqlstore.Store
	be  *sqlstore.Backend
	loc string // where the store is opened
}

func newPruneRig(t *testing.T, e enginetest.Engine, opts ...sqlstore.Option) *pruneRig {
	clk := clock.NewFake(time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC))
	loc := e.Loc(t)
	s := e.Open(t, loc, append([]sqlstore.Option{sqlstore.WithClock(clk)}, opts...)...)
	return &pruneRig{t: t, ctx: context.Background(), clk: clk, s: s, be: s.Backend(), loc: loc}
}

// done creates a run of key (kept when keep) and settles it done.
func (r *pruneRig) done(key string, keep bool) workflow.RunID {
	r.t.Helper()
	cs, err := r.be.Create(r.ctx, engine.NewRun{ID: journal.NewRunID(), Flow: "pr", Key: key, KeepKey: keep, Instance: journal.NewInstanceID(),
		Input: []byte(`{}`), InputFP: "sha256:pr/" + key, Codec: "json", KeyHash: "sha256", Version: 1})
	if err != nil {
		r.t.Fatal(err)
	}
	got, _, err := r.be.Claim(r.ctx, engine.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]engine.ServedFlow{"pr": {Versions: []engine.ServedVersion{{Version: 1}}}}})
	if err != nil || len(got) != 1 || got[0].Row.ID != cs[0].ID {
		r.t.Fatalf("claim: %d runs, %v", len(got), err)
	}
	if _, err := r.be.Settle(r.ctx, got[0].Lease, journal.Settlement{Run: cs[0].ID, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
		r.t.Fatal(err)
	}
	return cs[0].ID
}

func (r *pruneRig) prune(n int) int {
	r.t.Helper()
	got, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), KeysBefore: r.clk.Now().Add(-48 * time.Hour), N: n})
	if err != nil {
		r.t.Fatal(err)
	}
	return got
}

// TestPruneForgetsKeptKeysAfterTheWindow: a pruned run's kept key names it
// for the kept-keys window only (design 4.5, D9); after that Prune deletes
// its row and the key starts a new run (round 3 review I3: the rows of
// kept keys were kept for ever).
func TestPruneForgetsKeptKeysAfterTheWindow(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		old := r.done("acct-1", true)
		r.clk.Advance(time.Hour)
		if got := r.prune(10); got != 1 {
			t.Fatalf("prune took %d runs, want the kept run", got)
		}
		row, err := r.be.Get(r.ctx, workflow.RunRef{Flow: "pr", Key: "acct-1"})
		if err != nil || row.ID != old || row.Status != journal.RunDone {
			t.Fatalf("the kept key inside its window: %s %s, %v; want run %s done", row.ID, row.Status, err, old)
		}
		r.clk.Advance(48 * time.Hour)
		if got := r.prune(10); got != 0 {
			t.Fatalf("prune past the window answers %d, want 0: a forgotten key is no run", got)
		}
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: old}); err == nil {
			t.Fatalf("run %s is still kept past the kept-keys window", old)
		}
		if next := r.done("acct-1", true); next == old {
			t.Fatalf("the key past its window still names run %s", old)
		}
	})
}

// TestPruneBoundsRunsAndKeysApart: N bounds the runs of one prune and, by
// itself, the kept keys it forgets; its answer counts the runs.
func TestPruneBoundsRunsAndKeysApart(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		for _, k := range []string{"a", "b", "c"} {
			r.done(k, true)
		}
		r.clk.Advance(time.Hour)
		if got := r.prune(10); got != 3 {
			t.Fatalf("pruned %d runs, want 3", got)
		}
		r.clk.Advance(72 * time.Hour)
		for range 3 {
			r.done("", false)
		}
		r.clk.Advance(time.Hour)
		for i, want := range []struct{ runs, rows int }{{2, 2}, {1, 0}, {0, 0}} { // rows: what is left of 3 runs and 3 keys
			got := r.prune(2)
			var rows int
			if err := r.s.DB().QueryRowContext(r.ctx, "SELECT COUNT(*) FROM "+runsTable(e, r.loc)).Scan(&rows); err != nil {
				t.Fatal(err)
			}
			if got != want.runs || rows != want.rows {
				t.Fatalf("prune %d of at most 2: answers %d and leaves %d rows, want %d and %d", i+1, got, rows, want.runs, want.rows)
			}
		}
	})
}

// TestPruneWalksNoKeptRows: Prune reads final runs through the index
// (pruned, status, ended_at), so the kept keys pruned already and failed
// runs, however many, add nothing to a prune's cost (6.9; round 3 review
// I3). Measured at 100,000 rows with WFTEST_MEASURE set.
func TestPruneWalksNoKeptRows(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		table := runsTable(e, r.loc)
		tmpl := r.done("tmpl", true)
		r.clk.Advance(time.Hour)
		if got := r.prune(10); got != 1 {
			t.Fatalf("prune of the template: %d", got)
		}
		measure := func() time.Duration {
			const k = 10
			var total time.Duration
			for range k {
				r.done("", false)
				r.clk.Advance(time.Second)
				began := time.Now()
				if got := r.prune(1); got != 1 {
					t.Fatalf("prune took %d runs, want 1", got)
				}
				total += time.Since(began)
			}
			return total / k
		}
		base := measure()
		n := scaleN()
		cloneRun(t, r.s, table, string(tmpl), n) // n more pruned kept rows
		backlog := measure()
		t.Logf("one prune: %s beside one pruned kept row, %s beside %d", base.Round(time.Microsecond), backlog.Round(time.Microsecond), n+1)
		if backlog > 10*base+50*time.Millisecond {
			t.Fatalf("a prune beside %d pruned kept rows took %s, against %s beside one", n+1, backlog, base)
		}
	})
}

// TestPruneKeepsARunWithNoEndTime: a final run whose stored end time is
// unknown (0) is never pruned, whatever the cut-off (engine.Pruner: fail
// safe, a row whose end is unknown stays). An end of 0 sorts before every
// cut-off, so without the guard it would be the first row taken.
func TestPruneKeepsARunWithNoEndTime(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		id := r.done("", false)
		if _, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+runsTable(e, r.loc)+" SET ended_at = 0 WHERE id = '"+string(id)+"'"); err != nil {
			t.Fatal(err)
		}
		r.clk.Advance(1000 * time.Hour)
		if got := r.prune(10); got != 0 {
			t.Fatalf("prune took %d runs, want none: run %s has no end time", got, id)
		}
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); err != nil {
			t.Fatalf("run %s with no end time is gone: %v", id, err)
		}
	})
}

// childOf makes a run the child of another: Prune reads the parent column.
func (r *pruneRig) childOf(e enginetest.Engine, parent, child workflow.RunID) {
	r.t.Helper()
	q := "UPDATE " + runsTable(e, r.loc) + " SET parent = " + ph(e, 1) + " WHERE id = " + ph(e, 2)
	if _, err := r.s.DB().ExecContext(r.ctx, q, string(parent), string(child)); err != nil {
		r.t.Fatal(err)
	}
}

// TestPruneKeepsAChildUntilItsParentMayGo (design 6.2.1, Pruner): children
// that ended before the cut-off stay while their parent ended at or after it,
// however often Prune runs, and go once the cut-off passes the parent's end.
// Beside them a run with no parent is taken at once and counted once.
func TestPruneKeepsAChildUntilItsParentMayGo(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		free := r.done("", false)
		r.clk.Advance(time.Second)
		kids := []workflow.RunID{r.done("", false), r.done("", false), r.done("", false)}
		r.clk.Advance(time.Hour)
		parent := r.done("", false)
		for _, k := range kids {
			r.childOf(e, parent, k)
		}
		at := r.clk.Now() // the parent ended now: not before the cut-off
		gone := func(id workflow.RunID) bool {
			_, err := r.be.Get(r.ctx, workflow.RunRef{ID: id})
			return err != nil
		}
		for i, want := range []int{1, 0, 0} {
			if got, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: at, N: 10}); err != nil || got != want {
				t.Fatalf("prune %d at the parent's end took %d runs (%v), want %d", i+1, got, err, want)
			}
		}
		if !gone(free) || gone(parent) || gone(kids[0]) || gone(kids[1]) || gone(kids[2]) {
			t.Fatal("prune at the parent's end: want the run with no parent gone, and the family kept")
		}
		if got, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: at.Add(time.Second), N: 10}); err != nil || got != 4 {
			t.Fatalf("prune past the parent's end took %d runs (%v), want the family of 4", got, err)
		}
	})
}

// TestPruneCountsEachRunOnce: a prune of n runs that passes over children of
// a live parent on its way still takes n runs, each once.
func TestPruneCountsEachRunOnce(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		a := r.done("", false)
		r.clk.Advance(time.Second)
		kid := r.done("", false)
		r.clk.Advance(time.Second)
		b := r.done("", false)
		cs, err := r.be.Create(r.ctx, planRun()) // live
		if err != nil {
			t.Fatal(err)
		}
		r.childOf(e, cs[0].ID, kid)
		r.clk.Advance(time.Hour)
		if got := r.prune(2); got != 2 {
			t.Fatalf("prune took %d runs, want 2", got)
		}
		for id, want := range map[workflow.RunID]bool{a: false, b: false, kid: true} {
			if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); (err == nil) != want {
				t.Errorf("run %s there: %v, want %v", id, err == nil, want)
			}
		}
	})
}

// TestPruneGoesFromTheRoot (design 6.2.1, Pruner): in a family of three
// generations, where the grandchild ended first and the root last, prunes of
// one run at a time take the root, then its child, then the grandchild. The
// marks of all are made and answered in whatever step reads them, so none is
// left behind.
func TestPruneGoesFromTheRoot(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		var ids []workflow.RunID // the grandchild first
		for range 3 {
			ids = append(ids, r.done("", false))
			r.clk.Advance(time.Second)
		}
		r.childOf(e, ids[1], ids[0])
		r.childOf(e, ids[2], ids[1])
		r.clk.Advance(time.Hour)
		for i := 2; i >= 0; i-- {
			if got := r.prune(1); got != 1 {
				t.Fatalf("prune took %d runs, want 1", got)
			}
			for k, id := range ids {
				if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); (err == nil) != (k < i) {
					t.Fatalf("after %d prunes run %d of the family is there: %v", 3-i, k, err == nil)
				}
			}
		}
	})
}

// TestMadeKeyOutlivesItsMaker (design 6.2.1, Pruner): the kept key of a run
// that another run made is not forgotten while its maker exists, nor until the
// maker's end is before KeysBefore, whichever of the two is pruned first and
// though the maker was pruned before the key's run ended.
func TestMadeKeyOutlivesItsMaker(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		for _, makerFirst := range []bool{false, true} {
			r := newPruneRig(t, e)
			live := planRun()
			if _, err := r.be.Create(r.ctx, live); err != nil {
				t.Fatal(err)
			}
			nr := planRun()
			nr.Flow, nr.Key, nr.KeepKey, nr.MadeBy = "made", "order-9", true, live.ID
			if _, err := r.be.Create(r.ctx, nr); err != nil {
				t.Fatal(err)
			}
			end := func(id workflow.RunID) {
				t.Helper()
				if _, err := r.be.Cancel(r.ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			prune := func(keys time.Time) {
				t.Helper()
				if _, err := r.be.Prune(r.ctx, engine.PruneRequest{Before: r.clk.Now(), KeysBefore: keys, N: 10}); err != nil {
					t.Fatal(err)
				}
			}
			known := func() bool {
				_, err := r.be.Get(r.ctx, workflow.RunRef{Flow: "made", Key: "order-9"})
				return err == nil
			}
			first, second := nr.ID, live.ID
			if makerFirst {
				first, second = second, first
			}
			end(first)
			firstEnd := r.clk.Now()
			r.clk.Advance(time.Hour)
			prune(r.clk.Now())
			if !known() {
				t.Fatalf("maker first %v: the key is forgotten while one of the two still lives", makerFirst)
			}
			end(second)
			secondEnd := r.clk.Now()
			r.clk.Advance(time.Hour)
			prune(firstEnd.Add(time.Minute))
			if !known() {
				t.Fatalf("maker first %v: the key is forgotten though the later of the two ends is after KeysBefore", makerFirst)
			}
			prune(secondEnd.Add(time.Minute))
			if known() {
				t.Fatalf("maker first %v: the key is still known after both ends are before KeysBefore", makerFirst)
			}
		}
	})
}
