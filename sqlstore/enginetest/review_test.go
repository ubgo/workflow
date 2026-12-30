package enginetest_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// reviewRun is a queued run of flow f on version 1.
func reviewRun(flow, keyHash string) backend.NewRun {
	return backend.NewRun{ID: journal.NewRunID(), Flow: flow, Instance: journal.NewInstanceID(), Input: []byte(`{}`),
		InputFP: "sha256:r", Codec: "json", KeyHash: keyHash, Version: 1}
}

func reviewClaim(flow string, max int) backend.ClaimRequest {
	return backend.ClaimRequest{Node: "n", Max: max, Lease: time.Minute, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{flow: {Versions: []backend.ServedVersion{{Version: 1}}}}}
}

// TestClaimSkipsRunsItCannotOpen: many older runs need a key this worker
// does not hold. A claim must still find the one run it can open behind
// them, never read a fixed number of the oldest rows and come back empty.
func TestClaimSkipsRunsItCannotOpen(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()
		for range 40 {
			if _, err := be.Create(ctx, reviewRun("needs", "hmac-sha256/other")); err != nil {
				t.Fatal(err)
			}
		}
		clk.Advance(5 * time.Millisecond)
		open := reviewRun("needs", "sha256")
		if _, err := be.Create(ctx, open); err != nil {
			t.Fatal(err)
		}
		cs, _, err := be.Claim(ctx, reviewClaim("needs", 1))
		if err != nil {
			t.Fatal(err)
		}
		if len(cs) != 1 || cs[0].Row.ID != open.ID {
			t.Fatalf("claimed %d runs, want the one run this worker can open", len(cs))
		}
		withKey := reviewClaim("needs", 100)
		withKey.Holds = append(withKey.Holds, "hash:other")
		cs, _, err = be.Claim(ctx, withKey)
		if err != nil || len(cs) != 40 {
			t.Fatalf("a worker holding the key claimed %d of 40, %v", len(cs), err)
		}
	})
}

// TestReadsDoNotWrite: reading a run (its snapshot, input and view) takes
// no write lock and writes nothing, so readers never queue behind workers.
func TestReadsDoNotWrite(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		be := s.Backend()
		nr := reviewRun("reads", "sha256")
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

// TestRenewKeepsItsDeadline: on SQLite another connection holds the write
// lock; a renewal whose ctx ends in 300 ms must give up near then, not wait
// the connection's busy timeout (20 s) past the fence its caller set.
func TestRenewKeepsItsDeadline(t *testing.T) {
	e := enginetest.SQLite()
	ctx := context.Background()
	s := e.Open(t, e.Loc(t))
	be := s.Backend()
	if _, err := be.Create(ctx, reviewRun("renew", "sha256")); err != nil {
		t.Fatal(err)
	}
	cs, _, err := be.Claim(ctx, reviewClaim("renew", 1))
	if err != nil || len(cs) != 1 {
		t.Fatalf("claim: %d, %v", len(cs), err)
	}
	conn, err := s.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = conn.ExecContext(ctx, "ROLLBACK") }()
	rctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = be.Renew(rctx, cs[0].Row.ID, cs[0].Lease, time.Minute)
	took := time.Since(start)
	if err == nil {
		t.Fatal("a renewal went through while another connection held the write lock")
	}
	if took > 3*time.Second {
		t.Fatalf("the renewal waited %v past a 300 ms deadline", took)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the renewal's error %v is not the deadline", err)
	}
	_, _ = conn.ExecContext(ctx, "ROLLBACK")
	var busy int64
	if err := s.DB().QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busy); err != nil {
		t.Fatal(err)
	}
	if busy != 20000 {
		t.Fatalf("a connection's busy timeout is %d after the renewal, want 20000 back", busy)
	}
}

// TestPauseRacesCreate: on Postgres a run created while its queue is being
// paused must end paused or be created before the pause, never claimable
// in a paused queue.
// Also on a server, role or database whose default isolation is repeatable read.
func TestPauseRacesCreate(t *testing.T) {
	dsn := enginetestDSN(t)
	t.Run("read committed", func(t *testing.T) { pauseRacesCreate(t, enginetest.Postgres(dsn)) })
	t.Run("repeatable read by default", func(t *testing.T) { pauseRacesCreate(t, enginetest.Postgres(withDefaultIsolation(t, dsn))) })
}

// withDefaultIsolation is the DSN with sessions that are repeatable read unless
// they say otherwise.
func withDefaultIsolation(t *testing.T, dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		t.Skip("the test database's address is not a URL") // the error may hold it
	}
	q := u.Query()
	q.Set("default_transaction_isolation", "repeatable read")
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
	return u.String()
}

func pauseRacesCreate(t *testing.T, e enginetest.Engine) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	loc := e.Loc(t)
	a := e.Open(t, loc).Backend()
	b := e.Open(t, loc).Backend()
	for round := range 40 {
		q := "q" + string(rune('a'+round%26)) + time.Now().Format("150405.000000")
		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 4 {
			wg.Go(func() {
				<-start
				nr := reviewRun("pause", "sha256")
				nr.Queue = q
				if _, err := a.Create(ctx, nr); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Go(func() {
			<-start
			if err := b.SetPaused(ctx, backend.PauseTarget{Queue: q}, true); err != nil {
				t.Error(err)
			}
		})
		close(start)
		wg.Wait()
		req := reviewClaim("pause", 10)
		req.Queues = []string{q}
		cs, _, err := a.Claim(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if len(cs) != 0 {
			t.Fatalf("round %d: %d runs were claimed from a paused queue", round, len(cs))
		}
	}
}

func enginetestDSN(t *testing.T) string {
	dsn := os.Getenv(enginetest.EnvPostgres)
	if dsn == "" {
		t.Skip(enginetest.EnvPostgres + " is not set")
	}
	return dsn
}

// TestCreatedRunIsDueAtOnce: a run created due now is claimable by the very
// next claim, which reads the database's clock. The store's own estimate of
// that clock must never put the run a little in the future.
func TestCreatedRunIsDueAtOnce(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		be := e.Open(t, e.Loc(t)).Backend()
		for i := range 200 {
			if _, err := be.Create(ctx, reviewRun("due", "sha256")); err != nil {
				t.Fatal(err)
			}
			cs, _, err := be.Claim(ctx, reviewClaim("due", 1))
			if err != nil {
				t.Fatal(err)
			}
			if len(cs) != 1 {
				t.Fatalf("create %d: the run was not claimable at once", i)
			}
		}
	})
}

// TestVersionZeroStartTakesDefaults: a start that names no version (one
// made without the flow's body) runs on the current version, in that
// version's queue and priority unless it names its own; a version that
// limits its starts with SkipWhenFull refuses such a start, since judging
// it needs the body, unless the library made the start.
func TestVersionZeroStartTakesDefaults(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		be := e.Open(t, e.Loc(t)).Backend()
		req := reviewClaim("plain", 1)
		req.Flows = map[string]backend.ServedFlow{
			"plain": {Versions: []backend.ServedVersion{{Version: 1, Queue: "slow", Priority: 3}}},
			"skip":  {Versions: []backend.ServedVersion{{Version: 1, SkipWhenFull: true}}},
		}
		if _, _, err := be.Claim(ctx, req); err != nil {
			t.Fatal(err)
		}
		nr := reviewRun("plain", "sha256")
		nr.Version = 0
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		row, err := be.Get(ctx, workflow.RunRef{ID: nr.ID})
		if err != nil {
			t.Fatal(err)
		}
		if row.Version != 1 || row.Queue != "slow" || row.Priority != 3 {
			t.Fatalf("a version 0 start got version %d, queue %q, priority %d; want 1, slow, 3", row.Version, row.Queue, row.Priority)
		}
		own := reviewRun("plain", "sha256")
		own.Version, own.Queue, own.Priority = 0, "fast", 1
		if _, err := be.Create(ctx, own); err != nil {
			t.Fatal(err)
		}
		if row, err = be.Get(ctx, workflow.RunRef{ID: own.ID}); err != nil || row.Queue != "fast" || row.Priority != 1 {
			t.Fatalf("a start naming its own queue and priority got %q, %d (%v)", row.Queue, row.Priority, err)
		}
		skip := reviewRun("skip", "sha256")
		skip.Version = 0
		if _, err := be.Create(ctx, skip); !errors.Is(err, journal.ErrUnsupported) {
			t.Fatalf("a version 0 start of a SkipWhenFull version: %v, want ErrUnsupported", err)
		}
		skip.LibraryKey, skip.Key = true, "lib"
		if _, err := be.Create(ctx, skip); err != nil {
			t.Fatalf("a library start of a SkipWhenFull version: %v", err)
		}
		none := reviewRun("unknown", "sha256")
		none.Version = 0
		if _, err := be.Create(ctx, none); !errors.Is(err, journal.ErrUnsupported) {
			t.Fatalf("a version 0 start of a flow with no current version: %v, want ErrUnsupported", err)
		}
	})
}

// TestOperatorHoldsAWaitingRun: an operator's lease on a waiting run holds
// it like a worker's would: its due time passing under that lease does not
// let a worker claim it until the lease ends.
func TestOperatorHoldsAWaitingRun(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()
		nr := reviewRun("op", "sha256")
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		cs, _, err := be.Claim(ctx, reviewClaim("op", 1))
		if err != nil || len(cs) != 1 {
			t.Fatalf("claim: %d, %v", len(cs), err)
		}
		now, err := be.Now(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := be.Settle(ctx, cs[0].Lease, journal.Settlement{Run: nr.ID, Status: journal.RunWaiting, DueAt: now.Add(300 * time.Millisecond)}); err != nil {
			t.Fatal(err)
		}
		if _, err := be.AcquireForOperator(ctx, nr.ID); err != nil {
			t.Fatal(err)
		}
		clk.Advance(600 * time.Millisecond)
		cs, _, err = be.Claim(ctx, reviewClaim("op", 1))
		if err != nil {
			t.Fatal(err)
		}
		if len(cs) != 0 {
			t.Fatal("a worker claimed a waiting run an operator holds, once its due time passed")
		}
	})
}

// TestAdmitNeedsARunningRun: a claim that finds a dead holder's cancel
// request settles the run cancelled and keeps its token. The old lease must
// not admit it any more, nor bring it back queued.
func TestAdmitNeedsARunningRun(t *testing.T) {
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend()
		nr := reviewRun("adm", "sha256")
		nr.Limits = []journal.LimitKey{{Key: "L", Max: 1}}
		if _, err := be.Create(ctx, nr); err != nil {
			t.Fatal(err)
		}
		req := reviewClaim("adm", 1)
		req.Lease = 200 * time.Millisecond
		cs, _, err := be.Claim(ctx, req)
		if err != nil || len(cs) != 1 {
			t.Fatalf("claim: %d, %v", len(cs), err)
		}
		if _, err := be.Cancel(ctx, nr.ID); err != nil {
			t.Fatal(err)
		}
		clk.Advance(400 * time.Millisecond)
		if _, _, err := be.Claim(ctx, req); err != nil {
			t.Fatal(err)
		}
		_, _, err = be.Admit(ctx, backend.Admission{Run: nr.ID, Lease: cs[0].Lease, Keys: nr.Limits})
		if !errors.Is(err, journal.ErrLeaseLost) {
			t.Fatalf("an admission under the dead holder's lease: %v, want ErrLeaseLost", err)
		}
		row, err := be.Get(ctx, workflow.RunRef{ID: nr.ID})
		if err != nil || row.Status != journal.RunCancelled {
			t.Fatalf("the run is %s (%v), want cancelled", row.Status, err)
		}
	})
}
