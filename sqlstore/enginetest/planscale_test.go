package enginetest_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestSettleReadsNoWholeTable (Postgres): with one parent holding most of the
// runs, all ended, and the planner's statistics saying so, the end of a run
// with no children finds that out through the parent index. Joined to a
// recursion, the same question read the whole table at every end, but only once
// autovacuum had analyzed it, so a large fan-out was fast in one run and ran
// past its leases in the next.
func TestSettleReadsNoWholeTable(t *testing.T) {
	e := enginetest.PostgresOnly(t)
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
	runs := e.Table(loc, "runs")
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
	before := wholeReads(t, ctx, db, runs)
	settle(cs)
	if n := wholeReads(t, ctx, db, runs) - before; n != 0 {
		t.Fatalf("%d ends of runs with no children read the whole runs table %d times, want 0", ends, n)
	}
	wholeReadShows(t, ctx, db, runs)
}

// TestClaimIsBounded: a claim that asks for more runs than one
// transaction can lease well inside a lease takes a part of them, and the
// next claims take the rest, each run once.
func TestClaimIsBounded(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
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

// TestClaimAndPruneReadNoBacklog: 30,000 runs that ended at one moment, and then 11,000
// of them due, with fresh statistics. The statements the store sends to prune, and to
// find the parts of the claim index and the run in each that is due longest, take their
// few from an index, sorted by it, and scan nothing. The latter use the claim index
// alone: any other has the runs that ended too. Claim and Lacked share them: Lacked is
// asked, because it takes no run. The plans are those of the statements it really sent.
func TestClaimAndPruneReadNoBacklog(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		tmpl := r.done("", false)
		runs := e.Table(r.loc, "runs")
		cloneRun(t, r.s, runs, string(tmpl), 30000)
		db := r.s.DB()
		fresh := func() {
			t.Helper()
			stats := "ANALYZE"
			if e.Name == "postgres" {
				stats = "VACUUM ANALYZE " + runs
			}
			if _, err := db.Exec(stats); err != nil {
				t.Fatal(err)
			}
			db.SetMaxIdleConns(0) // a connection to SQLite reads the statistics when it opens
			db.SetMaxIdleConns(2)
		}
		var sent []sentQuery
		be := watchedStore(t, e, r.s, r.loc, &faults{seen: func(q string, args []driver.NamedValue) {
			vals := make([]any, len(args))
			for i, a := range args {
				vals[i] = a.Value
			}
			sent = append(sent, sentQuery{q, vals})
		}})
		// plan judges the plan of the first statement sent that has part in it, and arg,
		// if any, among its arguments. It reads the runs by index, if that is not empty.
		plan := func(what, part string, arg any, index string) {
			t.Helper()
			i := slices.IndexFunc(sent, func(s sentQuery) bool {
				return strings.Contains(s.q, part) && (arg == nil || slices.Contains(s.args, arg))
			})
			if i < 0 {
				t.Errorf("%s: the store sent no statement with %q", what, part)
				return
			}
			if bad, all := badPlan(t, e, db, runs, index, sent[i]); bad != "" {
				t.Errorf("%s: %q in the plan of\n%s\n%s", what, bad, sent[i].q, all)
			}
		}

		soon := r.clk.Now().Add(time.Hour)
		fresh()
		if n, err := be.Prune(r.ctx, backend.PruneRequest{Before: soon, KeysBefore: r.clk.Now().Add(-48 * time.Hour), N: 1}); err != nil || n == 0 {
			t.Fatalf("pruned %d runs, %v; want one at least", n, err)
		}
		plan("prune", "AND prune_wait IS NULL AND ended_at", string(journal.RunDone), "")
		plan("the runs that were put off", "AND prune_wait > ", string(journal.RunDone), "")
		plan("prune of old generations", "ORDER BY old_gen, id", nil, "")
		plan("the undo runs that wait for a run", "undo_of = ", nil, "")

		// About a third is due, and the rest has ended: were all of them due, any index that
		// begins with the queue would be as good, and Postgres would take one or the other.
		if _, err := db.Exec("UPDATE " + runs + " SET status = 'queued', needs = 'gone', claim_at = ended_at, wake_at = ended_at WHERE id LIKE 'c1%'"); err != nil {
			t.Fatal(err)
		}
		fresh()
		if got, err := be.Lacked(r.ctx, backend.LackedQuery{Before: soon}); err != nil || len(got.Runs) != 1 || got.Partial {
			t.Fatalf("lacked: %+v, %v; want one run", got, err)
		}
		byDue := claimIndex(t, e, db, runs)
		for _, col := range []string{"queue", "needs", "flow", "rank", "pin"} {
			plan("the walk from one "+col+" to the next", "(SELECT "+col+" FROM", nil, byDue)
		}
		plan("the run due longest", "ORDER BY claim_at, id", nil, byDue)
	})
}

// sentQuery is a query a store sent.
type sentQuery struct {
	q    string
	args []any
}

// claimIndex is the name of the index of the runs that have a claim time.
func claimIndex(t *testing.T, e enginetest.Engine, db *sql.DB, runs string) (name string) {
	t.Helper()
	q := "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = '" + runs + "' AND sql LIKE '%claim_at% IS NOT NULL%'"
	if e.Name == "postgres" {
		q = "SELECT indexname FROM pg_indexes WHERE tablename = '" + runs + "' AND indexdef LIKE '%claim_at IS NOT NULL%'"
	}
	if err := db.QueryRow(q).Scan(&name); err != nil {
		t.Fatalf("the claim index: %v", err)
	}
	return name
}

// badPlan is what in the plan of s reads more of the table runs than its answer needs: a
// scan of the table, or of an index where a search is possible, a sort, or another index
// than index, if that is not empty. The values a walk over an index found may be sorted:
// they are few. all is the whole plan. An index read from end to end is seen on SQLite
// alone: the plan of Postgres calls that an Index Scan too.
func badPlan(t *testing.T, e enginetest.Engine, db *sql.DB, runs, index string, s sentQuery) (bad, all string) {
	t.Helper()
	firstEntry := strings.Contains(s.q, "(SELECT queue FROM") // the first queue is the first entry of the index
	explain := "EXPLAIN QUERY PLAN "
	if e.Name == "postgres" {
		explain = "EXPLAIN "
	}
	rows, err := db.Query(explain+s.q, s.args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, parent, unused int
		var line string
		if e.Name == "postgres" {
			err = rows.Scan(&line)
		} else {
			err = rows.Scan(&id, &parent, &unused, &line)
		}
		if err != nil {
			t.Fatal(err)
		}
		all += line + "\n"
		walk := strings.HasPrefix(s.q, "WITH RECURSIVE")
		switch {
		case e.Name == "postgres": // the sort of a walk's values is the top node, without an arrow
			if strings.Contains(line, "Seq Scan") || strings.Contains(line, "->") && strings.Contains(line, "Sort") {
				bad = line
			}
		case strings.HasPrefix(line, "SCAN "+runs):
			if !strings.Contains(line, " INDEX ") || !firstEntry {
				bad = line
			}
			firstEntry = false
		case strings.Contains(line, "TEMP B-TREE") && (parent != 0 || !walk):
			bad = line
		}
		reads := strings.HasPrefix(line, "SCAN "+runs) || strings.HasPrefix(line, "SEARCH "+runs) || strings.Contains(line, "Scan") && strings.Contains(line, " on "+runs)
		if index != "" && reads && !strings.Contains(line, index) {
			bad = line
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return bad, all
}
