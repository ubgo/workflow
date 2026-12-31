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
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// queryRun is a queued run of flow "q", with labels.
func queryRun(labels map[string]string) backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: "q", Instance: journal.NewInstanceID(), Input: []byte(`{}`), InputFP: "sha256:q",
		Codec: "json", KeyHash: "sha256", Version: 1, Labels: labels}
}

func createRuns(t *testing.T, be *sqlstore.Backend, runs ...backend.NewRun) {
	t.Helper()
	if _, err := be.Create(context.Background(), runs...); err != nil {
		t.Fatal(err)
	}
}

// TestCancelMatchingInChunks: CancelMatching cancels every matching run
// across its chunks, and no more than Limit when one is given (once, it cancelled every match in one transaction).
func TestCancelMatchingInChunks(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		be := e.Open(t, e.Loc(t)).Backend()
		var runs []backend.NewRun
		for i := range 1200 {
			runs = append(runs, queryRun(map[string]string{"team": "a", "n": strconv.Itoa(i)}))
		}
		runs = append(runs, queryRun(map[string]string{"team": "b"}))
		createRuns(t, be, runs...)
		n, _, err := be.CancelMatching(ctx, backend.RunQuery{Labels: map[string]string{"team": "a"}, Limit: 700})
		if err != nil || n != 700 {
			t.Fatalf("CancelMatching with Limit 700: %d, %v", n, err)
		}
		n, _, err = be.CancelMatching(ctx, backend.RunQuery{Labels: map[string]string{"team": "a"}})
		if err != nil || n != 500 {
			t.Fatalf("CancelMatching of the rest: %d, %v; want 500", n, err)
		}
		left, err := be.Query(ctx, backend.RunQuery{Flow: "q", Statuses: []workflow.RunStatus{journal.RunQueued}})
		if err != nil || len(left.Runs) != 1 || left.Runs[0].Labels["team"] != "b" {
			t.Fatalf("queued after the cancels: %d runs, %v; want the one of team b", len(left.Runs), err)
		}
	})
}

// TestMeasureQueryByLabelReadsTheIndex: a query by label reads the runs that
// carry it through the label index, so 100,000 runs without it add
// nothing to its cost (6.9; once, labels were matched in Go over every run). Measured with WFTEST_MEASURE set.
func TestMeasureQueryByLabelReadsTheIndex(t *testing.T) {
	if os.Getenv(envMeasure) == "" {
		t.Skip(envMeasure + " is not set")
	}
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		be := s.Backend()
		tmpl := queryRun(nil)
		createRuns(t, be, tmpl)
		var marked []backend.NewRun
		for i := range 5 {
			marked = append(marked, queryRun(map[string]string{"team": "a", "n": strconv.Itoa(i)}))
		}
		createRuns(t, be, marked...)
		measure := func() time.Duration {
			const k = 10
			began := time.Now()
			for range k {
				page, err := be.Query(ctx, backend.RunQuery{Labels: map[string]string{"team": "a"}, Limit: 10})
				if err != nil || len(page.Runs) != 5 {
					t.Fatalf("query by label: %d runs, %v; want 5", len(page.Runs), err)
				}
			}
			return time.Since(began) / k
		}
		base := measure()
		n := scaleN()
		cloneRun(t, s, e.Table(loc, "runs"), string(tmpl.ID), n)
		if e.Name == "postgres" { // what autovacuum does soon after: until then a connection keeps the plan it made for a tiny table
			if _, err := s.DB().ExecContext(ctx, "ANALYZE "+e.Table(loc, "runs")); err != nil {
				t.Fatal(err)
			}
		}
		backlog := measure()
		t.Logf("a query by label: %s beside one other run, %s beside %d", base.Round(time.Microsecond), backlog.Round(time.Microsecond), n+1)
		if backlog > 10*base+50*time.Millisecond {
			t.Fatalf("a query by label beside %d other runs took %s, against %s beside one", n+1, backlog, base)
		}
	})
}

// TestQueryTakesNoWriteLock (SQLite): a Query reads while another
// connection holds the database's write lock, so an operator's scan never
// stalls renewals and settles behind it, nor waits for them.
func TestQueryTakesNoWriteLock(t *testing.T) {
	e := enginetest.SQLite()
	s := e.Open(t, e.Loc(t))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := s.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer conn.ExecContext(context.Background(), "ROLLBACK")
	qctx, qcancel := context.WithTimeout(ctx, 2*time.Second)
	defer qcancel()
	if _, err := s.Backend().Query(qctx, backend.RunQuery{}); err != nil {
		t.Fatalf("a query while another connection writes: %v", err)
	}
}

// TestReadsDoNotWrite: reading a run (its snapshot, input and view) takes
// no write lock and writes nothing, so readers never queue behind workers.
func TestReadsDoNotWrite(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		be := s.Backend()
		nr := queuedRun("reads", "sha256")
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		meta := sqlstore.DefaultTablePrefix
		if e.Name == "postgres" {
			meta = loc
		}
		writes := func() int64 {
			var n int64
			if err := s.DB().QueryRowContext(ctx, "SELECT n FROM "+meta+"meta WHERE id = 1").Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		before := writes()
		for range 3 {
			if _, err := be.Snapshot(ctx, nr.ID); err != nil {
				t.Fatal(err)
			}
			_, _ = be.Input(ctx, nr.ID, "")
		}
		if after := writes(); after != before {
			t.Fatalf("reads wrote: the write counter went from %d to %d", before, after)
		}
	})
}
