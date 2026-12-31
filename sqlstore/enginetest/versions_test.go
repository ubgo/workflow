package enginetest_test

import (
	"context"
	"database/sql/driver"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestMeasureVersionsWalksNoEndedRuns: Versions counts the runs not ended through
// the index that begins with status, flow and pin, so ended runs, however many, add nothing to its
// cost: a negated status would walk every row. Measured at 100,000 rows with
// WFTEST_MEASURE set.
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

// TestVersionsReadsNoSleepingRun: every worker asks Versions every few minutes, so it
// takes its counts from an index and reads the row of no run, however many sleep. The
// plan is that of the statement the store really sent, with fresh statistics.
func TestVersionsReadsNoSleepingRun(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		const n = 5_000
		sleepers(t, e, r, n)
		var sent []sentQuery
		be := watchedStore(t, e, r.s, r.loc, &faults{seen: func(q string, args []driver.NamedValue) {
			s := sentQuery{q: q}
			for _, a := range args {
				s.args = append(s.args, a.Value)
			}
			sent = append(sent, s)
		}})
		vs, err := be.Versions(r.ctx)
		if err != nil || len(vs) != 1 || vs[0].Runs != n || !vs[0].OldestDue.IsZero() {
			t.Fatalf("versions: %+v, %v; want one with %d runs and none due", vs, err, n)
		}
		i := slices.IndexFunc(sent, func(s sentQuery) bool { return strings.Contains(s.q, "GROUP BY flow, pin") })
		if i < 0 {
			t.Fatal("the store sent no statement that counts")
		}
		_, plan := badPlan(t, e, r.s.DB(), e.Table(r.loc, "runs"), "", sent[i])
		want := "COVERING INDEX"
		if e.Name == "postgres" {
			want = "Index Only Scan"
		}
		if !strings.Contains(plan, want) {
			t.Errorf("no %q in the plan of\n%s\n%s", want, sent[i].q, plan)
		}
	})
}

// TestVersionsPlansAnIndexBeforeTheFirstStatistics: a connection to Postgres keeps the
// plan of a statement it sent often. The one it made of Versions on a small table without
// statistics reads an index too, so many runs that ended since cost nothing before the
// first ANALYZE. A plan made with the statistics of a small table may read all of it.
func TestVersionsPlansAnIndexBeforeTheFirstStatistics(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	r := newPruneRig(t, e)
	db := r.s.DB()
	db.SetMaxOpenConns(1)
	tmpl := r.done("", false)
	for range 10 { // after five, Postgres may keep one plan for any arguments
		if _, err := r.be.Versions(r.ctx); err != nil {
			t.Fatal(err)
		}
	}
	cloneRun(t, r.s, e.Table(r.loc, "runs"), string(tmpl), 2_000)
	var name string
	var kept int
	if err := db.QueryRow("SELECT name, generic_plans FROM pg_prepared_statements WHERE statement LIKE 'SELECT flow, pin, COUNT(*)%'").Scan(&name, &kept); err != nil {
		t.Fatalf("the statement of Versions: %v", err)
	}
	if kept == 0 {
		t.Fatal("Postgres kept no plan of Versions, so this test shows nothing")
	}
	q := sentQuery{q: `EXECUTE "` + name + `" ('failed', 'changed', 1)`}
	if _, plan := badPlan(t, e, db, e.Table(r.loc, "runs"), "", q); strings.Contains(plan, "Seq Scan") {
		t.Errorf("the plan that is kept reads the whole table:\n%s", plan)
	}
}

// sleepers puts n runs into the store that sleep for a hundred years, by any clock,
// beside one that ended, and gives the planner fresh statistics.
func sleepers(t *testing.T, e enginetest.Engine, r *pruneRig, n int) {
	t.Helper()
	runs, db := e.Table(r.loc, "runs"), r.s.DB()
	cloneRun(t, r.s, runs, string(r.done("", false)), n)
	at := strconv.FormatInt(r.clk.Now().AddDate(100, 0, 0).UnixNano(), 10)
	stats := "ANALYZE"
	if e.Name == "postgres" {
		stats = "VACUUM ANALYZE " + runs
	}
	for _, q := range []string{"UPDATE " + runs + " SET status = 'waiting', wake_at = " + at + ", claim_at = " + at + ", due_at = " + at + " WHERE id LIKE 'c%'", stats} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	db.SetMaxIdleConns(0) // a connection to SQLite reads the statistics when it opens
	db.SetMaxIdleConns(2)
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

// TestReadingAFlowsVersionsWaitsForNobody: another client holds the row of the flow, on
// SQLite the write lock of the file. Its version setting can be read all the same.
func TestReadingAFlowsVersionsWaitsForNobody(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, limited(t, time.Minute), e, nil)
		if _, _, err := r.be.Claim(r.ctx, claimOf("plan", 1)); err != nil { // it makes the row
			t.Fatal(err)
		}
		conn, err := r.s.DB().Conn(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		hold := []string{"BEGIN IMMEDIATE"}
		if e.Name == "postgres" {
			hold = []string{"BEGIN", "SELECT 1 FROM " + e.Table(r.loc, "flows") + " WHERE name = 'plan' FOR UPDATE"}
		}
		for _, q := range hold {
			if _, err := conn.ExecContext(r.ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		defer func() { _, _ = conn.ExecContext(context.WithoutCancel(r.ctx), "ROLLBACK") }()
		ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		defer cancel()
		if got, err := r.be.FlowVersion(ctx, backend.FlowVersionOp{Flow: "plan"}); err != nil || got.Current != 1 {
			t.Fatalf("read version %d, %v; want 1", got.Current, err)
		}
	})
}
