package backendtest_test

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

const nodesListedCase, beatCase, beatFlowCase = "nodes/listed-with-what-they-serve", "nodes/heartbeat-counts", "nodes/heartbeat-leaves-the-flow-row"

// eachNode changes every node of the list.
func eachNode(change func(*backend.NodeInfo)) on {
	return on{nodes: func(ns []backend.NodeInfo) []backend.NodeInfo {
		for i := range ns {
			change(&ns[i])
		}
		return ns
	}}
}

var nodeFaults = []fault{
	{"a dead node is live for ever", []string{"nodes/silent-node-is-not-live", "versions/fleet-follows-the-live-nodes"},
		always(on{request: func(r *backend.ClaimRequest) { r.LiveWithin = 1000 * time.Hour }})},
	{"a renewal does not count as being seen", []string{"nodes/renewal-keeps-a-node-live"}, func(b *memory.Backend) on {
		var claimed time.Time
		return on{
			request: func(*backend.ClaimRequest) { claimed, _ = b.Now(context.Background()) },
			count: func(c *backend.VersionCount) {
				now, _ := b.Now(context.Background())
				c.Served = c.Served && now.Sub(claimed) <= 3*time.Second
			},
		}
	}},
	{"the nodes are in no order", []string{nodesListedCase, beatCase}, always(on{nodes: func(ns []backend.NodeInfo) []backend.NodeInfo { slices.Reverse(ns); return ns }})},
	{"a node says no bodies", []string{nodesListedCase, beatCase}, always(eachNode(func(n *backend.NodeInfo) { n.Bodies = nil }))},
	{"a node says no versions", []string{nodesListedCase, beatFlowCase}, always(eachNode(func(n *backend.NodeInfo) {
		for _, bodies := range n.Bodies {
			for i := range bodies {
				bodies[i].Version = 0
			}
		}
	}))},
	{"a node says no time", []string{nodesListedCase}, always(eachNode(func(n *backend.NodeInfo) { n.Seen = time.Time{} }))},
	{"a silent node stays listed", []string{nodesListedCase}, func(b *memory.Backend) on {
		return on{nodes: func([]backend.NodeInfo) []backend.NodeInfo {
			ns, _ := b.Nodes(context.Background(), time.Hour)
			return ns
		}}
	}},
	{"a heartbeat is ignored", []string{beatCase, beatFlowCase}, always(on{beat: func(context.Context, backend.NodeInfo) error { return nil }})},
	{"a heartbeat makes the flow row", []string{beatFlowCase}, func(b *memory.Backend) on {
		return on{beat: func(ctx context.Context, n backend.NodeInfo) error {
			req := backend.ClaimRequest{Node: n.Node, LiveWithin: time.Minute, Flows: map[string]backend.ServedFlow{}}
			for name := range n.Bodies {
				req.Flows[name] = backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1}}}
			}
			_, _, err := b.Claim(ctx, req)
			return err
		}}
	}},
	{"a node that leaves stays", []string{"nodes/one-that-leaves-is-gone"}, always(on{leave: func(context.Context, string) error { return nil }})},
	{"every node leaves", []string{"nodes/one-that-leaves-is-gone"}, func(b *memory.Backend) on {
		return on{leave: func(ctx context.Context, _ string) error {
			ns, err := b.Nodes(ctx, time.Hour)
			for _, n := range ns {
				_ = b.Leave(ctx, n.Node)
			}
			return err
		}}
	}},
	{"the default queue has no pause", []string{"pause/default-queue"}, pauses(func(t backend.PauseTarget) bool { return t != backend.PauseTarget{} })},
}
