package enginetest_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// badRow finds, in each table with a number column, the rows that sideOf made for "bad".
var badRow = map[string]string{
	"runs":        "id LIKE 'bad%'",
	"records":     "run LIKE 'bad%'",
	"flows":       "name = 'bad'",
	"flow_nodes":  "node = 'bad'",
	"limits":      "lkey = 'bad'",
	"run_limits":  "lkey = 'bad'",
	"pauses":      "flow = 'bad'",
	"schedules":   "name = 'bad'",
	"buckets":     "bkey = 'bad'",
	"groups":      "parent LIKE 'bad%'",
	"group_parts": "parent LIKE 'bad%'",
	"group_ends":  "parent LIKE 'bad%'",
	"gone":        "run = 'bad'",
}

// numberCols are the columns that hold a number, as the database has them, with their tables.
func numberCols(t *testing.T) (cols [][2]string) {
	t.Helper()
	r := newRig(t, limited(t, time.Minute), enginetest.SQLite(), nil)
	rows, err := r.s.DB().QueryContext(r.ctx, `SELECT m.name, c.name
		FROM sqlite_master m
		JOIN pragma_table_info(m.name) c
		WHERE m.type = 'table' AND c.type IN ('INTEGER', 'REAL')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var c [2]string
		if err := rows.Scan(&c[0], &c[1]); err != nil {
			t.Fatal(err)
		}
		c[0] = strings.TrimPrefix(c[0], sqlstore.DefaultTablePrefix)
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return cols
}

// sideOf makes one of each thing that a worker, a prune or a list comes to, with side in
// its name: a run asked to cancel whose worker is dead, a run that holds the slot of a limit
// and is dead too, one that waits for the slot, a parent with a group of two children of
// which one ended, an ended run, a schedule, a bucket, and a due run.
func sideOf(r *deadRig, side string) {
	r.t.Helper()
	add := func(name string) {
		nr := planRun()
		nr.ID = workflow.RunID(side + "-" + name)
		r.add(nr)
	}
	start := func(name string) backend.Claimed {
		add(name)
		return r.take(workflow.RunID(side + "-" + name))[0]
	}
	r.finish(start("ended"))
	start("dead")
	if _, err := r.be.Cancel(r.ctx, workflow.RunID(side+"-dead")); err != nil {
		r.t.Fatal(err)
	}
	if !r.admit(start("holder"), side) || r.admit(start("waiter"), side) {
		r.t.Fatal("setting: the slot went to the wrong run")
	}
	p := start("parent")
	putChildCall(r.t, r.ctx, r.be, p, "kids#0", journal.KindSpawn)
	for i, name := range []string{"first", "second"} {
		kid := childRun(p, "kids#0", side+name, 2, i)
		kid.ID = workflow.RunID(side + "-" + name)
		r.add(kid)
	}
	r.finish(r.take(workflow.RunID(side + "-first"))[0])
	r.settle(p, journal.Settlement{Status: journal.RunWaiting})
	sched := backend.ScheduleRow{Hash: side, Next: r.clk.Now(), Def: workflow.ScheduleDef{Flow: "f", Name: side,
		Spec: cron.Spec{Expr: "0 * * * *"}, Input: []byte(`{}`), Revision: 1}}
	if err := r.be.PutSchedule(r.ctx, sched, false); err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.s.Buckets().Take(r.ctx, side, 10, 1, 1); err != nil {
		r.t.Fatal(err)
	}
	if _, _, err := r.be.Claim(r.ctx, claimBy(side, time.Minute, 0, "plan", side)); err != nil { // a worker, and a flow
		r.t.Fatal(err)
	}
	add("due")
}

// TestATextInAnyNumberColumnStopsNoOther (SQLite, which allows it): a number column of the
// rows of some runs, a flow, a worker, a limit, a schedule holds a text. Whatever goes over the
// rows of many does its work for all others. The columns are those the database has, so a
// new one is in it too.
func TestATextInAnyNumberColumnStopsNoOther(t *testing.T) {
	check := func(t *testing.T, table, col string) {
		r := newDeadRig(t, enginetest.SQLite())
		sideOf(r, "bad")
		sideOf(r, "good")
		if err := r.be.SetPaused(r.ctx, backend.PauseTarget{Flow: "bad"}, true); err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.DB().ExecContext(r.ctx, "INSERT INTO "+r.e.Table(r.loc, "gone")+" (run, ended_at) VALUES ('bad', 1)"); err != nil {
			t.Fatal(err)
		}
		if table != "" {
			res, err := r.s.DB().ExecContext(r.ctx, "UPDATE "+r.e.Table(r.loc, table)+" SET "+col+" = 'high' WHERE "+badRow[table])
			if err != nil {
				t.Fatal(err)
			}
			if n, err := res.RowsAffected(); err != nil || n == 0 {
				t.Fatalf("setting: %d rows damaged, %v", n, err)
			}
		}
		r.clk.Advance(2 * time.Minute) // every lease is over
		worksForGood(r)
	}
	t.Run("setting", func(t *testing.T) { check(t, "", "") }) // nothing is damaged
	seen := map[string]bool{}
	for _, c := range numberCols(t) {
		table, col := c[0], c[1]
		if seen[table] = true; table == "meta" || strings.HasPrefix(table, "migrat") { // of the whole store
			continue
		}
		if badRow[table] == "" {
			t.Errorf("badRow has no rows of the table %s", table)
			continue
		}
		t.Run(table+" "+col, func(t *testing.T) { check(t, table, col) })
	}
	for table := range badRow {
		if !seen[table] {
			t.Errorf("no table %s has a number column", table)
		}
	}
}

// worksForGood has a worker, a prune and every list go over the rows of both sides, and
// checks what becomes of the good ones.
func worksForGood(r *deadRig) {
	t := r.t
	t.Helper()
	ids := func(rows []backend.RunRow) (out []workflow.RunID) {
		for _, row := range rows {
			out = append(out, row.ID)
		}
		return out
	}
	damaged := func(what string, err error) { // a list names the rows it leaves out
		t.Helper()
		if d := (*backend.DamagedError)(nil); err != nil && !errors.As(err, &d) {
			t.Errorf("%s: %v", what, err)
		}
	}
	has := func(what string, got []workflow.RunID, want ...workflow.RunID) {
		t.Helper()
		for _, id := range want {
			if !slices.Contains(got, id) {
				t.Errorf("%s: %v, and %s is not among them", what, got, id)
			}
		}
	}

	if err := r.be.Heartbeat(r.ctx, backend.NodeInfo{Node: "good", Bodies: map[string][]backend.ServedVersion{"bad": {{Version: 1}}, "good": {{Version: 1}}}}); err != nil {
		t.Errorf("a heartbeat: %v", err)
	}
	cs, _, err := r.be.Claim(r.ctx, claimBy("n1", time.Minute, 50, "plan", "bad", "good"))
	if err != nil {
		t.Fatalf("a claim: %v", err)
	}
	var claimed []workflow.RunID
	for _, c := range cs {
		claimed = append(claimed, c.Row.ID)
	}
	has("a claim", claimed, "good-due", "good-holder", "good-second")
	if got := r.status("good-dead"); got != workflow.StatusCancelled {
		t.Errorf("the dead worker's run is %s, want cancelled", got)
	}

	due, err := r.be.FireDue(r.ctx, 10)
	if err != nil || !slices.Contains(schedNames(due), "good") {
		t.Errorf("the due schedules: %v, %v", schedNames(due), err)
	}
	all, err := r.be.ListSchedules(r.ctx)
	if damaged("the schedules", err); !slices.Contains(schedNames(all), "good") {
		t.Errorf("the schedules: %v", schedNames(all))
	}
	page, err := r.be.Query(r.ctx, backend.RunQuery{})
	damaged("the list of runs", err)
	has("the list of runs", ids(page.Runs), "good-due", "good-dead", "good-ended", "good-holder", "good-waiter", "good-parent", "good-first", "good-second")
	waiters, err := r.be.Waiters(r.ctx, "", 10)
	damaged("the keys with waiters", err)
	has("the keys with waiters", ids(waiters), "good-waiter")
	holders, _, err := r.be.Holders(r.ctx, "good", 10)
	damaged("the holders", err)
	has("the holders", ids(holders), "good-holder")
	if n, _, err := r.be.Holding(r.ctx, "good"); err != nil || n == 0 {
		t.Errorf("%d runs hold the good key, %v", n, err)
	}
	if _, err := r.be.Lacked(r.ctx, backend.LackedQuery{Before: r.clk.Now()}); err != nil {
		t.Errorf("what no worker holds the key of: %v", err)
	}
	vs, err := r.be.Versions(r.ctx)
	if err != nil || !slices.ContainsFunc(vs, func(v backend.VersionCount) bool { return v.Flow == "plan" && v.Served }) {
		t.Errorf("the versions: %+v, %v; want those of plan, served", vs, err)
	}
	nodes, err := r.be.Nodes(r.ctx, time.Hour)
	if err != nil || !slices.ContainsFunc(nodes, func(n backend.NodeInfo) bool { return n.Node == "good" }) {
		t.Errorf("the workers: %+v, %v", nodes, err)
	}
	if _, err := r.s.Buckets().Take(r.ctx, "good", 10, 1, 1); err != nil {
		t.Errorf("a bucket: %v", err)
	}

	r.clk.Advance(time.Hour)
	if _, err := r.be.Prune(r.ctx, backend.PruneRequest{Before: r.clk.Now(), KeysBefore: r.clk.Now(), N: 50}); err != nil {
		t.Errorf("a prune: %v", err)
	}
	for _, id := range []workflow.RunID{"good-ended", "good-dead"} {
		if _, err := r.be.Get(r.ctx, workflow.RunRef{ID: id}); !errors.Is(err, workflow.ErrNotFound) {
			t.Errorf("%s was not pruned: %v", id, err)
		}
	}
	_, _, err = r.be.CancelMatching(r.ctx, backend.RunQuery{Flow: "plan"})
	damaged("a cancel of all", err)
	for _, id := range []workflow.RunID{"good-waiter", "good-parent"} {
		if got := r.status(id); got != workflow.StatusCancelled {
			t.Errorf("after the cancel of all %s is %s", id, got)
		}
	}
}
