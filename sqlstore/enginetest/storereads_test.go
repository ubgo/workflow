package enginetest_test

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAQueryWithTheLargestLimitEnds: a Limit of math.MaxInt is as good as none. When
// it does not end, its goroutine goes on until the test program ends.
func TestAQueryWithTheLargestLimitEnds(t *testing.T) {
	check := func(t *testing.T, b interface {
		backend.Backend
		backend.Querier
	}) {
		ctx := context.Background()
		for range 3 {
			if _, err := b.Create(ctx, planRun()); err != nil {
				t.Fatal(err)
			}
		}
		if p, err := b.Query(ctx, backend.RunQuery{Flow: "plan", Limit: 10}); err != nil || len(p.Runs) != 3 {
			t.Fatalf("setting: %d runs, %v", len(p.Runs), err)
		}
		type answer struct {
			n   int
			err error
		}
		got := make(chan answer, 1)
		go func() {
			p, err := b.Query(ctx, backend.RunQuery{Flow: "plan", Limit: math.MaxInt})
			got <- answer{len(p.Runs), err}
		}()
		select {
		case a := <-got:
			if a.err != nil || a.n != 3 {
				t.Errorf("%d runs, %v; want 3", a.n, a.err)
			}
		case <-time.After(10 * time.Second):
			t.Error("the query of three runs is not over after ten seconds")
		}
	}
	t.Run("memory", func(t *testing.T) { check(t, memory.New()) })
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) { check(t, e.Open(t, e.Loc(t)).Backend()) })
}

// TestAViewOfTheStoreWaitsForNoWriter: another connection has an open write on the run.
// The backend's View reads the run as it was committed, and so should the store's.
func TestAViewOfTheStoreWaitsForNoWriter(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, loc, nr := context.Background(), e.Loc(t), planRun()
		s := e.Open(t, loc)
		be := s.Backend()
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		tx, err := e.Open(t, loc).DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := tx.ExecContext(ctx, "UPDATE "+e.Table(loc, "runs")+" SET calls = calls WHERE id = "+ph(e, 1), string(nr.ID)); err != nil {
			t.Fatal(err)
		}
		for _, v := range []struct {
			name string
			read func(context.Context) error
		}{
			{"Backend.View", func(ctx context.Context) error { _, err := be.View(ctx, nr.ID); return err }}, // the setting
			{"Store.View", func(ctx context.Context) error { _, err := s.View(ctx, nr.ID); return err }},
			{"Store.Snapshot", func(ctx context.Context) error { _, err := s.Snapshot(ctx, nr.ID); return err }},
		} {
			short, cancel := context.WithTimeout(ctx, 2*time.Second)
			if err := v.read(short); err != nil {
				t.Errorf("%s beside an open write: %v", v.name, err)
			}
			cancel()
		}
	})
}

// TestARefundPutBackIsTimedByTheDatabase: a refund was saved, put back since its action
// never ran, and then made. The time it was made is that of its own write, as for a refund that
// was never put back: not one that the database's clock had passed before the write began.
func TestARefundPutBackIsTimedByTheDatabase(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		s := e.Open(t, e.Loc(t))
		be := s.Backend()
		if _, err := be.Create(ctx, planRun()); err != nil {
			t.Fatal(err)
		}
		cs, _, err := be.Claim(ctx, planClaim(1))
		if err != nil || len(cs) != 1 {
			t.Fatalf("setting: %d runs, %v", len(cs), err)
		}
		c := cs[0]
		q := "SELECT CAST((julianday('now') - 2440587.5) * 86400000000.0 AS INTEGER)"
		if e.Name == "postgres" {
			q = "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000 AS BIGINT)"
		}
		clock := func() time.Time { // read beside the store, so its estimate is not set anew
			t.Helper()
			var us int64
			if err := s.DB().QueryRowContext(ctx, q).Scan(&us); err != nil {
				t.Fatal(err)
			}
			return time.UnixMicro(us).UTC()
		}
		put := func(key string, status journal.Status, started time.Time) {
			t.Helper()
			if err := be.Put(ctx, c.Row.ID, c.Lease, journal.Record{Key: key, ID: key, Kind: journal.KindDo, Action: "bank.refund",
				Status: status, Attempt: 1, Compensates: "pay#0", Started: started}); err != nil {
				t.Fatal(err)
			}
		}
		const n = 20
		for i := range n {
			key := fmt.Sprintf("back%d#0", i)
			put(key, journal.StatusRunning, time.Now())
			put(key, journal.StatusRetry, time.Time{}) // its action never ran
		}
		if _, err := be.Now(ctx); err != nil { // the store reads the clock here
			t.Fatal(err)
		}
		time.Sleep(8 * time.Second) // its estimate falls behind by a thousandth
		before := map[string]time.Time{}
		for i := range n {
			for _, key := range []string{fmt.Sprintf("back%d#0", i), fmt.Sprintf("plain%d#0", i)} {
				before[key] = clock()
				put(key, journal.StatusRunning, time.Now())
			}
		}
		v, err := be.View(ctx, c.Row.ID)
		if err != nil || len(v.Records) != 2*n {
			t.Fatalf("setting: %d records, %v", len(v.Records), err)
		}
		early := map[bool]int{}
		for _, r := range v.Records {
			if by := before[r.Key].Sub(r.Started); by > 0 {
				early[r.Key[0] == 'b']++
				t.Logf("%s began %v before its own write", r.Key, by)
			}
		}
		if early[false] > 0 {
			t.Fatalf("setting: %d refunds that were never put back are early too", early[false])
		}
		if early[true] > 0 {
			t.Errorf("%d of %d refunds that were put back once have a time before their write began", early[true], n)
		}
	})
}
