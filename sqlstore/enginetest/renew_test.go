package enginetest_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestRenewWritesTheNodeAQuarterOfLiveWithin: a renewal writes its node's
// last-seen time at most once per quarter of LiveWithin, as a claim does,
// not once a second (once, a worker with many passes wrote its node row every second whatever LiveWithin was).
func TestRenewWritesTheNodeAQuarterOfLiveWithin(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		loc := e.Loc(t)
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, loc, sqlstore.WithClock(clk)).Backend()
		nodes := strings.TrimSuffix(e.Table(loc, "runs"), "runs") + "flow_nodes"
		if _, err := be.Create(ctx, backend.NewRun{ID: journal.NewRunID(), Flow: "rn", Instance: journal.NewInstanceID(), Input: []byte(`{}`),
			InputFP: "sha256:rn", Codec: "json", KeyHash: "sha256", Version: 1}); err != nil {
			t.Fatal(err)
		}
		got, _, err := be.Claim(ctx, backend.ClaimRequest{Node: "n1", Max: 1, Lease: time.Minute, Holds: []string{"codec:json"}, LiveWithin: time.Minute,
			Flows: map[string]backend.ServedFlow{"rn": {Versions: []backend.ServedVersion{{Version: 1}}}}})
		if err != nil || len(got) != 1 {
			t.Fatalf("claim: %d runs, %v", len(got), err)
		}
		seen := func() int64 {
			t.Helper()
			var v int64
			if err := be.Store().DB().QueryRowContext(ctx, "SELECT seen FROM "+nodes+" WHERE flow = 'rn' AND node = 'n1'").Scan(&v); err != nil {
				t.Fatal(err)
			}
			return v
		}
		first := seen()
		clk.Advance(1200 * time.Millisecond) // past a second, well inside a quarter of the minute
		// Renew's bool says whether a cancel was asked; only the error matters here.
		if _, err := be.Renew(ctx, got[0].Row.ID, got[0].Lease, time.Minute); err != nil {
			t.Fatalf("renew: %v", err)
		}
		if now := seen(); now != first {
			t.Fatalf("a renewal 1.2s after the claim wrote the node's time again (LiveWithin 1m)")
		}
		beat := func(version int) {
			t.Helper()
			if err := be.Heartbeat(ctx, backend.NodeInfo{Node: "n1", Bodies: map[string][]backend.ServedVersion{"rn": {{Version: version}}}}); err != nil {
				t.Fatalf("heartbeat: %v", err)
			}
		}
		if beat(1); seen() != first {
			t.Fatalf("a heartbeat 1.2s after the claim wrote the node's time again (LiveWithin 1m)")
		}
		if beat(2); seen() == first {
			t.Fatal("a heartbeat with other versions than the claim wrote nothing")
		}
	})
}

// TestRenewalLeavesAFullPoolInTime (SQLite; design 6.5): the app holds the only
// connection of the pool it shares with the store. A renewal, or a read, that
// waits for it ends with its own ctx.
func TestRenewalLeavesAFullPoolInTime(t *testing.T) {
	e := enginetest.SQLite()
	r := newDeadRig(t, e)
	c := r.running(nil)
	r.s.DB().SetMaxOpenConns(1)
	conn, err := r.s.DB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(4*time.Second, func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	at := time.Now()
	_, err = r.be.Renew(ctx, c.Row.ID, c.Lease, time.Minute)
	if d := time.Since(at); d > time.Second {
		t.Fatalf("a renewal with a 200 ms deadline came back after %v: %v", d, err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel2()
	at = time.Now()
	if _, err := r.be.Get(ctx2, workflow.RunRef{ID: c.Row.ID}); err == nil || time.Since(at) > time.Second {
		t.Fatalf("a read with a 200 ms deadline came back after %v: %v", time.Since(at), err)
	}
}

// TestRenewKeepsItsDeadline: on SQLite another connection holds the write
// lock; a renewal whose ctx ends in 300 ms must give up near then, not wait
// the connection's busy timeout (20 s) past the fence its caller set.
func TestRenewKeepsItsDeadline(t *testing.T) {
	e := enginetest.SQLite()
	ctx := context.Background()
	s := e.Open(t, e.Loc(t))
	be := s.Backend()
	if _, err := be.Create(ctx, queuedRun("renew", "sha256")); err != nil {
		t.Fatal(err)
	}
	cs, _, err := be.Claim(ctx, claimOf("renew", 1))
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
