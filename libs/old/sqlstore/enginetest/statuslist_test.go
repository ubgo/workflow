package enginetest_test

import (
	"database/sql/driver"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAListOfARareStatusWalksNoOtherRun: a page of the failed runs, say, is what an
// operator asks for beside many ended ones. On SQLite it reads the index that begins with
// status, flow and pin, not the runs in the order of their ids, with statistics or
// without. The pages hold each run once, in the order of the ids, over all versions.
func TestAListOfARareStatusWalksNoOtherRun(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newPruneRig(t, e)
		runs, db := e.Table(r.loc, "runs"), r.s.DB()
		tmpl := string(r.done("", false))
		cloneRun(t, r.s, runs, tmpl, 2_000)
		do := func(q string) {
			t.Helper()
			if _, err := db.Exec(q); err != nil {
				t.Fatal(err)
			}
		}
		state := "CAST(replace(CAST(state AS TEXT), '" + tmpl + "', id) AS BLOB)" // the saved state names the run too
		if e.Name == "postgres" {
			state = "convert_to(replace(convert_from(state, 'UTF8'), '" + tmpl + "', id), 'UTF8')"
		}
		do("UPDATE " + runs + " SET state = " + state)
		// Forty of them failed, in two flows of two versions each, mixed by id.
		do("UPDATE " + runs + " SET status = 'failed', ended_at = 0 WHERE id LIKE 'c1_3' OR id LIKE 'c1_4' OR id LIKE 'c1_5' OR id LIKE 'c1_6'")
		do("UPDATE " + runs + " SET flow = 'other' WHERE id LIKE 'c1_4' OR id LIKE 'c1_5'")
		do("UPDATE " + runs + " SET pin = 7 WHERE id LIKE 'c1_5' OR id LIKE 'c1_6'")
		var sent []sentQuery
		be := watchedStore(t, e, r.s, r.loc, &faults{seen: func(q string, args []driver.NamedValue) {
			s := sentQuery{q: q}
			for _, a := range args {
				s.args = append(s.args, a.Value)
			}
			sent = append(sent, s)
		}})
		ids := func(f func(i int) []int) (want []string) {
			for i := range 10 {
				for _, last := range f(i) {
					want = append(want, "c1"+strconv.Itoa(i)+strconv.Itoa(last))
				}
			}
			return want
		}
		list := func(q backend.RunQuery) (got []string) {
			t.Helper()
			for q.Limit = 7; ; {
				p, err := be.Query(r.ctx, q)
				if err != nil {
					t.Fatal(err)
				}
				for _, run := range p.Runs {
					got = append(got, string(run.ID))
				}
				if q.After = p.Next; p.Next == "" {
					return got
				}
			}
		}
		failed := []workflow.RunStatus{journal.RunFailed}
		for _, analyzed := range []bool{false, true} {
			if analyzed {
				do("ANALYZE")
				db.SetMaxIdleConns(0) // a connection to SQLite reads the statistics when it opens
				db.SetMaxIdleConns(2)
			}
			for _, c := range []struct {
				name string
				q    backend.RunQuery
				want []string
			}{
				{"a status", backend.RunQuery{Statuses: failed}, ids(func(int) []int { return []int{3, 4, 5, 6} })},
				{"a status of a flow", backend.RunQuery{Statuses: failed, Flow: "other"}, ids(func(int) []int { return []int{4, 5} })},
				{"a flow", backend.RunQuery{Flow: "other"}, ids(func(int) []int { return []int{4, 5} })},
			} {
				sent = nil
				if got := list(c.q); !slices.Equal(got, c.want) {
					t.Errorf("%s: the pages hold %v, want %v", c.name, got, c.want)
				}
				if e.Name == "postgres" { // it picks a plan by its statistics
					continue
				}
				for _, s := range sent {
					if !strings.Contains(s.q, "ORDER BY id") && !strings.Contains(s.q, "ORDER BY r.id") {
						continue
					}
					_, plan := badPlan(t, e, db, runs, "", s)
					for _, want := range []string{
						"(status=? AND flow=? AND pin=? AND id>?)", // the runs of a version
						"(status=? AND flow=? AND pin>?)",          // the steps to the next one
						"(status=? AND flow>?)",
						"(status>?)",
						"SEARCH r USING INDEX sqlite_autoindex_flow_runs_1 (id=?)", // the rows of those that were found
					} {
						if !strings.Contains(plan, want) {
							t.Errorf("%s, analyzed %v: no %q in the plan of\n%s\n%s", c.name, analyzed, want, s.q, plan)
						}
					}
					if strings.Contains(plan, "SCAN p") || strings.Contains(plan, "SCAN r") {
						t.Errorf("%s, analyzed %v: a walk over all runs in the plan of\n%s\n%s", c.name, analyzed, s.q, plan)
					}
					break
				}
			}
		}
	})
}
