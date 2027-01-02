package enginetest_test

import (
	"context"
	"testing"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestNodeRowsAreForgottenAfterTheWindow: a worker has a new node id at each
// start and no call tells the backend a node stopped, so a node's row is
// forgotten once it has not been seen for the node-rows window, when a new
// node first serves the flow; rows seen within the window stay:
// otherwise every restart adds rows that each claim reads.
func TestNodeRowsAreForgottenAfterTheWindow(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx := context.Background()
		clk := clock.NewFake(time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC))
		loc := e.Loc(t)
		s := e.Open(t, loc, sqlstore.WithClock(clk), sqlstore.WithNodeRows(time.Hour))
		be := s.Backend()
		claim := func(node string) {
			t.Helper()
			if _, _, err := be.Claim(ctx, backend.ClaimRequest{Node: node, Max: 0, Lease: 30 * time.Second, LiveWithin: time.Minute,
				Flows: map[string]backend.ServedFlow{"nr": {Versions: []backend.ServedVersion{{Version: 1}}}}}); err != nil {
				t.Fatal(err)
			}
		}
		rows := func() []string {
			t.Helper()
			r, err := s.DB().QueryContext(ctx, "SELECT node FROM "+e.Table(loc, "flow_nodes")+" WHERE flow = 'nr' ORDER BY node")
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			var out []string
			for r.Next() {
				var n string
				_ = r.Scan(&n)
				out = append(out, n)
			}
			if err := r.Err(); err != nil {
				t.Fatal(err)
			}
			return out
		}
		claim("old-1")
		claim("old-2")
		clk.Advance(50 * time.Minute)
		claim("recent")
		clk.Advance(20 * time.Minute) // old-1 and old-2 last seen 70 minutes ago, recent 20
		claim("new")
		got := rows()
		if len(got) != 2 || got[0] != "new" || got[1] != "recent" {
			t.Fatalf("node rows %v, want [new recent]: the rows past the window are forgotten, the others kept", got)
		}
	})
}
