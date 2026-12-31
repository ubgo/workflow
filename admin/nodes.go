package admin

import (
	"context"
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

// Node is one worker process and the versions it serves, per flow.
type Node struct {
	Node  string           `json:"node"`  // the name of the process
	Flows map[string][]int `json:"flows"` // the versions it serves, by flow; never nil
	Seen  time.Time        `json:"seen"`  // its last sign of life
}

// Nodes lists the worker processes seen within WithNodesWithin.
func (a *Admin) Nodes(ctx context.Context) ([]Node, error) {
	if err := a.need(OpNodes); err != nil {
		return nil, err
	}
	ns, err := a.eng.Nodes(ctx, a.opt.nodesWithin)
	if err != nil {
		return nil, err
	}
	out := make([]Node, 0, len(ns))
	for _, n := range ns {
		out = append(out, nodeOf(n))
	}
	return out, nil
}

// nodeOf is a worker process as the admin shows it. Flows is never nil, so a
// reader of the list needs no check.
func nodeOf(n backend.NodeInfo) Node {
	out := Node{Node: n.Node, Flows: map[string][]int{}, Seen: n.Seen}
	for flow := range n.Bodies {
		if vs := n.Versions(flow); len(vs) > 0 {
			out.Flows[flow] = vs
		}
	}
	return out
}

// Health is whether the backend answers, and the runs of older versions that no body
// serves.
type Health struct {
	OK bool      `json:"ok"` // always true: a backend that does not answer is an error
	At time.Time `json:"at"` // the backend's clock
	// Stranded are live runs pinned to an older version than this engine's
	// newest body of their flow, that nothing serves: a body was deleted too
	// early.
	Stranded []VersionCount `json:"stranded"`
}

// Health reads the backend's clock and the stranded runs.
func (a *Admin) Health(ctx context.Context) (Health, error) {
	now, err := a.eng.Backend().Now(ctx)
	if err != nil {
		return Health{}, err
	}
	st, err := a.eng.Stranded(ctx)
	if err != nil {
		return Health{}, err
	}
	return Health{OK: true, At: now, Stranded: versionsOf(st)}, nil
}
