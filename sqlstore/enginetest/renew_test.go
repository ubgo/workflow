package enginetest_test

import (
	"context"
	"strings"
	"testing"
	"time"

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
	each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		loc := e.Loc(t)
		clk := clock.NewFake(time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC))
		be := e.Open(t, loc, sqlstore.WithClock(clk)).Backend()
		nodes := strings.TrimSuffix(runsTable(e, loc), "runs") + "flow_nodes"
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
			if err := be.Heartbeat(ctx, backend.NodeInfo{Node: "n1", Flows: map[string][]int{"rn": {version}}}); err != nil {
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
