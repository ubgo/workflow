package enginetest_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestEndedRunsLeaveTheKeyCount (SQLite): a run that ends marks its limit
// rows not live, so a SkipWhenFull start counts only the key's live runs
// and never scans the key's history; a skip still sees a live holder.
func TestEndedRunsLeaveTheKeyCount(t *testing.T) {
	e := enginetest.SQLite()
	s := e.Open(t, e.Loc(t))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	fl := workflow.Define("live-flow", func(ctx workflow.Ctx, i int) (int, error) { return i, nil }).
		LimitBy(1, func(int) string { return "live:k" }, workflow.SkipWhenFull())
	eng := engine.New(s.Backend(), engine.Poll(10*time.Millisecond))
	w := eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	wctx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Start(wctx) }()
	defer func() { stop(); <-done }()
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
}
