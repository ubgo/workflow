package enginetest_test

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// planRun is a run of flow "plan" due now.
func planRun() backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: "plan", Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:plan", Codec: "json", KeyHash: "sha256", Version: 1}
}

// planClaim asks for up to n runs of flow "plan".
func planClaim(n int) backend.ClaimRequest {
	return backend.ClaimRequest{Node: "n1", Max: n, Lease: time.Minute, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{"plan": {Versions: []backend.ServedVersion{{Version: 1}}}}}
}

// TestSettleReadsNoWholeTable (Postgres; design 6.13): with one parent
// holding most of the runs, all ended, and the planner's statistics saying
// so, the end of a run with no children finds that out through the parent
// index. Joined to a recursion, the same question read the whole table at
// every end, but only once autovacuum had analyzed it, so a large fan-out was
// fast in one run and ran past its leases in the next.
func TestSettleReadsNoWholeTable(t *testing.T) {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip("needs Postgres (" + enginetest.EnvPostgres + ")")
	}
	e := enginetest.Postgres(dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	loc := e.Loc(t)
	s := e.Open(t, loc)
	be, db := s.Backend(), s.DB()
	db.SetMaxOpenConns(1) // one connection, whose counters the test flushes itself

	settle := func(cs []backend.Claimed) {
		t.Helper()
		for _, c := range cs {
			if _, err := be.Settle(ctx, c.Lease, journal.Settlement{Run: c.Row.ID, Status: journal.RunDone, Output: []byte(`1`)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	const ends = 20 // past the runs after which Postgres may keep one plan for a statement
	for range ends + 1 {
		if _, err := be.Create(ctx, planRun()); err != nil {
			t.Fatal(err)
		}
	}
	first, _, err := be.Claim(ctx, planClaim(1))
	if err != nil || len(first) != 1 {
		t.Fatalf("claim: %d runs, %v", len(first), err)
	}
	settle(first)
	runs := runsTable(e, loc)
	// 5,000 ended children of the run that ended, copies of it.
	if _, err := db.ExecContext(ctx, "INSERT INTO "+runs+" SELECT (jsonb_populate_record(r, jsonb_build_object('id', 'kid-' || g, 'parent', '"+string(first[0].Row.ID)+"'))).* FROM "+
		runs+" r, generate_series(1, 5000) g WHERE r.id = $1", string(first[0].Row.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "ANALYZE "+runs); err != nil {
		t.Fatal(err)
	}
	cs, _, err := be.Claim(ctx, planClaim(ends))
	if err != nil || len(cs) != ends {
		t.Fatalf("claim: %d runs, %v; want %d", len(cs), err, ends)
	}
	scans := func() (n int64) {
		t.Helper()
		for _, q := range []string{"SELECT pg_stat_force_next_flush()", "SELECT pg_stat_clear_snapshot()"} {
			if _, err := db.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.QueryRowContext(ctx, "SELECT seq_scan FROM pg_stat_user_tables WHERE relname = $1", runs).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := scans()
	settle(cs)
	if n := scans() - before; n != 0 {
		t.Fatalf("%d ends of runs with no children read the whole runs table %d times, want 0", ends, n)
	}
}

// TestClaimIsBounded (design 6.4): a claim that asks for more runs than one
// transaction can lease well inside a lease takes a part of them, and the
// next claims take the rest, each run once.
func TestClaimIsBounded(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		be := e.Open(t, e.Loc(t)).Backend()
		const n, most = 230, 100
		news := make([]backend.NewRun, n)
		for i := range news {
			news[i] = planRun()
		}
		if _, err := be.Create(ctx, news...); err != nil {
			t.Fatal(err)
		}
		seen := map[workflow.RunID]bool{}
		var sizes string
		for {
			cs, _, err := be.Claim(ctx, planClaim(n))
			if err != nil {
				t.Fatal(err)
			}
			if len(cs) == 0 {
				break
			}
			if len(cs) > most {
				t.Fatalf("one claim leased %d runs, want at most %d", len(cs), most)
			}
			sizes += " " + strconv.Itoa(len(cs))
			for _, c := range cs {
				if seen[c.Row.ID] {
					t.Fatalf("run %s was claimed twice", c.Row.ID)
				}
				seen[c.Row.ID] = true
			}
		}
		if len(seen) != n {
			t.Fatalf("%d runs claimed (%s), want %d", len(seen), sizes, n)
		}
	})
}
