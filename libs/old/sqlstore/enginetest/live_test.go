package enginetest_test

import (
	"context"
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestEndedRunsLeaveTheKeyCount (SQLite): a run that ends marks its limit
// rows not live, so a SkipWhenFull start counts only the key's live runs
// and never scans the key's history.
func TestEndedRunsLeaveTheKeyCount(t *testing.T) {
	e := enginetest.SQLite()
	loc := e.Loc(t)
	s := e.Open(t, loc)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	fl := workflow.Define("live-flow", func(ctx workflow.Ctx, i int) (int, error) { return i, nil }).
		LimitBy(1, func(int) string { return "live:k" }, workflow.SkipWhenFull())
	eng := engine.New(s.Backend(), engine.Poll(10*time.Millisecond))
	w := eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	stop := launch(ctx, w)
	defer stop() // how it ends is not this test's question
	for i := range 3 {
		h, err := fl.Start(ctx, eng, i)
		if err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		if _, err := h.Result(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var live, all int
	q := "SELECT COALESCE(SUM(live), 0), COUNT(*) FROM " + sqlstore.DefaultTablePrefix + "run_limits"
	if err := s.DB().QueryRowContext(ctx, q).Scan(&live, &all); err != nil {
		t.Fatal(err)
	}
	if all != 3 || live != 0 {
		t.Fatalf("limit rows: %d live of %d, want 0 of 3", live, all)
	}
	// the statement of a start that counts them, and its plan
	var count sentQuery
	watched := watchedStore(t, e, s, loc, &faults{seen: func(q string, args []driver.NamedValue) {
		if !strings.Contains(q, "COUNT(*)") || !strings.Contains(q, "run_limits") {
			return
		}
		count = sentQuery{q: q}
		for _, a := range args {
			count.args = append(count.args, a.Value)
		}
	}})
	nr := planRun()
	nr.Limits = []journal.LimitKey{{Key: "live:k", Max: 1, SkipWhenFull: true}}
	if _, err := watched.Create(ctx, nr); err != nil {
		t.Fatal(err)
	}
	if count.q == "" {
		t.Fatal("the start sent no statement that counts the runs of its key")
	}
	if _, plan := badPlan(t, e, s.DB(), sqlstore.DefaultTablePrefix+"runs", "", count); !strings.Contains(plan, "key_hash=? AND live=?") {
		t.Errorf("the count of a key reads its ended runs too:\n%s", plan)
	}
}
