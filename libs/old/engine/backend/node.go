package backend

import (
	"context"
	"time"
)

// NodeInfo is one worker as the backend knows it.
type NodeInfo struct {
	Node string // its id (engine.Node)
	// Bodies are the versions it serves of each flow, by the name of the flow.
	Bodies map[string][]ServedVersion
	Seen   time.Time // its last sign of life, by the backend's clock
}

// Versions returns the versions of a flow that the worker serves; nil when it
// serves none.
func (n NodeInfo) Versions(flow string) []int {
	var out []int
	for _, b := range n.Bodies[flow] {
		out = append(out, b.Version)
	}
	return out
}

// NodeKeeper is the interface of CapNodes: a list of the workers that run.
type NodeKeeper interface {
	// Heartbeat saves that a worker lives and what it serves, with the backend's
	// time (NodeInfo.Seen is ignored). It never changes the mode or the current
	// version of a flow; the next Claim does that, and counts this worker. A
	// backend may skip the write when a claim or a renewal made one less than a
	// quarter of LiveWithin ago.
	Heartbeat(ctx context.Context, n NodeInfo) error
	// Nodes lists the workers seen within the given time, by id, each with the
	// flows it was seen on.
	Nodes(ctx context.Context, within time.Duration) ([]NodeInfo, error)
	// Leave forgets a worker that stopped cleanly: it is in no list any more,
	// and no flow waits for it before its current version moves. An unknown
	// worker is no error.
	Leave(ctx context.Context, node string) error
}
