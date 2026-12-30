package enginetest_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// allNamed fails the test when a run has a limit row and its named column says
// that it never named a key.
func allNamed(t *testing.T, e enginetest.Engine, loc string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	db := e.Open(t, loc).DB()
	if n := countOf(t, ctx, db, "SELECT COUNT(*) FROM "+runsTable(e, loc)+" r WHERE r.named = 0 AND EXISTS (SELECT 1 FROM "+tableName(e, loc, "run_limits")+" l WHERE l.run = r.id)"); n != 0 {
		t.Errorf("%d runs have limit rows and are not marked named", n)
	}
}

// TestNamedMarksRunsWithLimits: the column named is 1 on a run that named a
// limit key, at its start or later from its body, and 0 on any other. A later
// release skips the limit rows of the others, so every release must write it.
// TestDifferential checks the same after hundreds of random calls.
func TestNamedMarksRunsWithLimits(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		loc := e.Loc(t)
		s := e.Open(t, loc)
		be, ctx := s.Backend(), t.Context()
		key := []journal.LimitKey{{Key: "k", Max: 5}}
		atStart, inBody, never := reviewRun("named", "sha256"), reviewRun("named", "sha256"), reviewRun("named", "sha256")
		atStart.Limits = key
		if _, err := be.Create(ctx, atStart, inBody, never); err != nil {
			t.Fatal(err)
		}
		cs, _, err := be.Claim(ctx, reviewClaim("named", 3))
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
		if n := countOf(t, ctx, s.DB(), "SELECT COUNT(*) FROM "+runsTable(e, loc)+" WHERE named = 1"); n != 2 {
			t.Errorf("%d runs are marked named, want the two that named a key", n)
		}
	})
}
