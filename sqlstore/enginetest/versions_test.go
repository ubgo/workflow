package enginetest_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestMeasureVersionsWalksNoEndedRuns: Versions counts the runs not ended through
// the index (status, flow, pin), so ended runs, however many, add nothing to
// its cost (6.9): a negated status would walk every row. Measured at 100,000 rows with WFTEST_MEASURE set.
func TestMeasureVersionsWalksNoEndedRuns(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		table := e.Table(r.loc, "runs")
		tmpl := r.done("", false)
		measure := func() time.Duration {
			const k = 10
			var total time.Duration
			for range k {
				began := time.Now()
				if _, err := r.be.Versions(r.ctx); err != nil {
					t.Fatal(err)
				}
				total += time.Since(began)
			}
			return total / k
		}
		base := measure()
		n := scaleN()
		cloneRun(t, r.s, table, string(tmpl), n)
		backlog := measure()
		t.Logf("Versions: %s beside one ended run, %s beside %d", base.Round(time.Microsecond), backlog.Round(time.Microsecond), n+1)
		if backlog > 10*base+5*time.Millisecond {
			t.Fatalf("Versions beside %d ended runs took %s, against %s beside one", n+1, backlog, base)
		}
	})
}

// allNamed fails the test when a run has a limit row and its named column says
// that it never named a key.
func allNamed(t *testing.T, e enginetest.Engine, loc string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	db := e.Open(t, loc).DB()
	if n := countOf(t, ctx, db, "SELECT COUNT(*) FROM "+e.Table(loc, "runs")+" r WHERE r.named = 0 AND EXISTS (SELECT 1 FROM "+e.Table(loc, "run_limits")+" l WHERE l.run = r.id)"); n != 0 {
		t.Errorf("%d runs have limit rows and are not marked named", n)
	}
}

// TestNamedMarksRunsWithLimits: the column named is 1 on a run that named a
// limit key, at its start or later from its body, and 0 on any other. A later
// release skips the limit rows of the others, so every release must write it.
// TestDifferential checks the same after hundreds of random calls.
func TestNamedMarksRunsWithLimits(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		loc := e.Loc(t)
		s := e.Open(t, loc)
		be, ctx := s.Backend(), t.Context()
		key := []journal.LimitKey{{Key: "k", Max: 5}}
		atStart, inBody, never := queuedRun("named", "sha256"), queuedRun("named", "sha256"), queuedRun("named", "sha256")
		atStart.Limits = key
		if _, err := be.Create(ctx, atStart, inBody, never); err != nil {
			t.Fatal(err)
		}
		cs, _, err := be.Claim(ctx, claimOf("named", 3))
		if err != nil || len(cs) != 3 {
			t.Fatalf("claim took %d runs, %v; want 3", len(cs), err)
		}
		for _, c := range cs {
			if c.Row.ID == inBody.ID {
				if ok, _, err := be.Admit(ctx, backend.Admission{Run: inBody.ID, Lease: c.Lease, Keys: key}); err != nil || !ok {
					t.Fatalf("admit: %v, %v", ok, err)
				}
			}
		}
		allNamed(t, e, loc)
		if n := countOf(t, ctx, s.DB(), "SELECT COUNT(*) FROM "+e.Table(loc, "runs")+" WHERE named = 1"); n != 2 {
			t.Errorf("%d runs are marked named, want the two that named a key", n)
		}
	})
}
