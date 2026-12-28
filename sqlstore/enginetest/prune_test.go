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
	got, err := r.be.Claim(r.ctx, engine.ClaimRequest{Node: "n1", Max: 1, Lease: 30 * time.Second, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]engine.ServedFlow{"pr": {Versions: []engine.ServedVersion{{Version: 1}}}}})
	if err != nil || len(got) != 1 || got[0].Row.ID != cs[0].ID {
		r.t.Fatalf("claim: %d runs, %v", len(got), err)
	}
	if err := r.be.Settle(r.ctx, got[0].Lease, journal.Settlement{Run: cs[0].ID, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
		r.t.Fatal(err)
	}
	return cs[0].ID
}

func (r *pruneRig) prune(n int) int {
	r.t.Helper()
	got, err := r.be.Prune(r.ctx, r.clk.Now(), n)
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
		r := newPruneRig(t, e, sqlstore.WithKeptKeys(48*time.Hour))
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
		if got := r.prune(10); got != 1 {
			t.Fatalf("prune past the window took %d rows, want the kept key's", got)
		}
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: old}); err == nil {
			t.Fatalf("run %s is still kept past the kept-keys window", old)
		}
		if next := r.done("acct-1", true); next == old {
			t.Fatalf("the key past its window still names run %s", old)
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
