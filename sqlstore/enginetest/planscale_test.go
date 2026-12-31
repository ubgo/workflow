package enginetest_test

import (
	"context"
	"database/sql"
	"os"
	"strconv"
	"strings"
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

// TestClaimAndPruneReadNoBacklog (design 6.9): 30,000 runs due, or ended, at one
// moment, with fresh statistics. The claim's and the prune's query take their
// few from the index, sorted by it, and scan nothing.
func TestClaimAndPruneReadNoBacklog(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		tmpl := r.done("", false)
		runs := runsTable(e, r.loc)
		cloneRun(t, r.s, runs, string(tmpl), 30000)
		db := r.s.DB()
		exec := func(q string) {
			t.Helper()
			if _, err := db.Exec(q); err != nil {
				t.Fatal(err)
			}
		}
		plan := func(what, q string) {
			t.Helper()
			pre := "EXPLAIN QUERY PLAN "
			if e.Name == "postgres" {
				pre = "EXPLAIN "
			}
			rows, err := db.Query(pre + q)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			cols, _ := rows.Columns()
			var text []string
			for rows.Next() {
				v := make([]any, len(cols))
				for i := range v {
					v[i] = new(sql.NullString)
				}
				if err := rows.Scan(v...); err != nil {
					t.Fatal(err)
				}
				text = append(text, v[len(v)-1].(*sql.NullString).String)
			}
			all := strings.Join(text, "\n")
			for _, bad := range []string{"Sort", "Seq Scan", "TEMP B-TREE", "SCAN"} {
				if strings.Contains(all, bad) {
					t.Errorf("%s: %s in its plan:\n%s", what, bad, all)
					return
				}
			}
		}
		fresh := func() {
			t.Helper()
			if e.Name == "postgres" {
				exec("VACUUM ANALYZE " + runs)
				return
			}
			exec("ANALYZE")
			db.SetMaxIdleConns(0) // a connection reads the statistics when it opens
			db.SetMaxIdleConns(2)
		}
		far := strconv.FormatInt(r.clk.Now().Add(time.Hour).UnixNano(), 10)
		fresh()
		plan("prune", "SELECT id, parent, made_by, keep_key, library, key_ref, ended_at FROM "+runs+" WHERE pruned = 0 AND status = 'done' AND prune_wait IS NULL AND ended_at > 0 AND ended_at < "+far+" ORDER BY prune_wait, ended_at, id LIMIT 500")
		plan("prune of old generations", "SELECT id, old_gen FROM "+runs+" WHERE old_gen >= 0 AND old_gen < "+far+" AND (old_gen > 0 OR id > '') ORDER BY old_gen, id LIMIT 500")
		exec("UPDATE " + runs + " SET status = 'queued', claim_at = ended_at, wake_at = ended_at WHERE id LIKE 'c%'")
		fresh()
		var needs string
		if err := db.QueryRow("SELECT needs FROM " + runs + " LIMIT 1").Scan(&needs); err != nil {
			t.Fatal(err)
		}
		plan("claim", "SELECT id, claim_at FROM "+runs+" WHERE queue = '' AND needs = '"+needs+"' AND flow = 'pr' AND rank = 0 AND pin = 1 AND claim_at <= "+far+" ORDER BY claim_at, id LIMIT 9")
	})
}
