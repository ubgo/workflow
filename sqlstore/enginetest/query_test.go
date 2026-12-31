package enginetest_test

import (
	"context"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

func createRuns(t *testing.T, be *sqlstore.Backend, runs ...backend.NewRun) {
	t.Helper()
	if _, err := be.Create(context.Background(), runs...); err != nil {
		t.Fatal(err)
	}
}

// TestCancelMatchingInChunks: CancelMatching cancels every matching run
// across its chunks, and no more than Limit when one is given. Each chunk is a
// transaction of its own (once, it cancelled every match in one, which held every row
// until the last).
func TestCancelMatchingInChunks(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, loc := context.Background(), e.Loc(t)
		s := e.Open(t, loc)
		var commits atomic.Int64
		be := watchedStore(t, e, s, loc, &faults{every: func(what string) {
			if what == "COMMIT" {
				commits.Add(1)
			}
		}})
		var runs []backend.NewRun
		for i := range 1200 {
			runs = append(runs, queryRun(map[string]string{"team": "a", "n": strconv.Itoa(i)}))
		}
		runs = append(runs, queryRun(map[string]string{"team": "b"}))
		createRuns(t, be, runs...)
		before := commits.Load()
		n, _, err := be.CancelMatching(ctx, backend.RunQuery{Labels: map[string]string{"team": "a"}, Limit: 700})
		if err != nil || n != 700 {
			t.Fatalf("CancelMatching with Limit 700: %d, %v", n, err)
		}
		if n := commits.Load() - before; n < 2 {
			t.Errorf("CancelMatching of 700 runs made %d commits, want one for each 500 runs", n)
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
// nothing to its cost. Measured with WFTEST_MEASURE set.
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
// no write lock and writes nothing, so readers never queue behind workers. On SQLite
// each write adds to a counter as it takes the one write lock. On Postgres another
// client holds the run's row, so a read that locks it would wait, and the row must stay
// as it was written before.
func TestReadsDoNotWrite(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, limited(t, time.Minute), e, nil)
		id := r.create("plan")
		c := claimID(t, r.ctx, r.be, id)[id]
		if err := r.be.Put(r.ctx, id, c.Lease, savedCall(c.Begun.Attempt)); err != nil {
			t.Fatal(err)
		}
		// writes names the last write: the counter, or the transaction that wrote the row.
		writes := func() (n string) {
			t.Helper()
			q := "SELECT n FROM " + e.Table(r.loc, "meta") + " WHERE id = 1"
			if e.Name == "postgres" {
				q = "SELECT xmin::text FROM " + e.Table(r.loc, "runs") + " WHERE id = '" + string(id) + "'"
			}
			if err := r.s.DB().QueryRowContext(r.ctx, q).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		before := writes()
		release := func() {}
		if e.Name == "postgres" {
			release = holdRow(t, r.s.DB(), e.Table(r.loc, "runs"), id)
		}
		ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second) // ends the wait of a read that locks
		defer cancel()
		for range 3 {
			if _, err := r.be.Snapshot(ctx, id); err != nil {
				t.Errorf("a snapshot beside a held row: %v", err)
			}
			if _, err := r.be.Input(ctx, id, "a#0"); err != nil {
				t.Errorf("an input beside a held row: %v", err)
			}
			if _, err := r.be.View(ctx, id); err != nil {
				t.Errorf("a view beside a held row: %v", err)
			}
		}
		release()
		if after := writes(); after != before {
			t.Fatalf("reads wrote: the last write was %s, and is %s", before, after)
		}
		if _, err := r.be.Renew(r.ctx, id, c.Lease, time.Hour); err != nil {
			t.Fatal(err)
		}
		if writes() == before {
			t.Fatal("a renewal does not show as a write: the check above sees nothing")
		}
	})
}
