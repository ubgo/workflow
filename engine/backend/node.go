package backend

import (
	"context"
	"time"
)

// NodeInfo is one worker process.
type NodeInfo struct {
	Node string
	// Bodies are the bodies it serves, per flow, as the node declared them in
	// its claims (ServedFlow.Versions).
	Bodies map[string][]ServedVersion
	Seen   time.Time
}

// Versions are the versions of a flow the node has a body of, in the order it
// declared them; nil when it serves none.
func (n NodeInfo) Versions(flow string) []int {
	var out []int
	for _, b := range n.Bodies[flow] {
		out = append(out, b.Version)
	}
	return out
}

// NodeKeeper is the optional ability CapNodes names.
type NodeKeeper interface {
	// Heartbeat records that the node lives and what it serves, by the
	// backend's clock (Seen is ignored). It changes nothing of a flow itself:
	// mode and current version move with the next claim, which counts the node.
	// What a claim or a renewal wrote less than a quarter of LiveWithin ago need
	// not be written again.
	Heartbeat(ctx context.Context, n NodeInfo) error
	// Nodes lists the nodes seen within the window, by id, each with the flows
	// it was seen on.
	Nodes(ctx context.Context, within time.Duration) ([]NodeInfo, error)
	// Leave forgets a node that stopped cleanly: from now on it is in no list
	// and holds no flow's version back. An unknown node is no error.
	Leave(ctx context.Context, node string) error
}
