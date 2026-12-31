package admin

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
)

// Node is one worker process and the versions it serves, per flow.
type Node struct {
	Node  string           `json:"node"`
	Flows map[string][]int `json:"flows"`
	Seen  time.Time        `json:"seen"`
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

// VersionCount is how many live runs of a flow are pinned to one version,
// and whether a body serves them.
type VersionCount struct {
	Flow      string    `json:"flow"`
	Pin       int       `json:"pin"`
	Runs      int       `json:"runs"`
	Served    bool      `json:"served"`
	OldestDue time.Time `json:"oldestDue,omitzero"`
}

// Versions counts the live runs per flow and pinned version: when a
// version's count is 0, its body can be deleted.
func (a *Admin) Versions(ctx context.Context) ([]VersionCount, error) {
	vs, err := a.eng.Versions(ctx)
	if err != nil {
		return nil, err
	}
	return versionsOf(vs), nil
}

func versionsOf(vs []backend.VersionCount) []VersionCount {
	out := make([]VersionCount, 0, len(vs))
	for _, v := range vs {
		out = append(out, VersionCount{Flow: v.Flow, Pin: v.Pin, Runs: v.Runs, Served: v.Served, OldestDue: v.OldestDue})
	}
	slices.SortFunc(out, func(x, y VersionCount) int {
		switch {
		case x.Flow != y.Flow:
			if x.Flow < y.Flow {
				return -1
			}
			return 1
		}
		return x.Pin - y.Pin
	})
	return out
}

// FlowVersions is a flow's version setting, its live nodes and its log.
type FlowVersions struct {
	Flow    string          `json:"flow"`
	Mode    string          `json:"mode"` // "fleet" or "set"
	Current int             `json:"current"`
	Ramp    int             `json:"ramp,omitempty"`
	RampPct int             `json:"rampPct,omitempty"`
	Rev     int64           `json:"rev"`
	Nodes   []Node          `json:"nodes"`
	Log     []VersionChange `json:"log"`
}

// VersionChange is one entry of a flow's version log.
type VersionChange struct {
	At      time.Time `json:"at"`
	By      string    `json:"by,omitempty"`
	Current int       `json:"current"`
	Ramp    int       `json:"ramp,omitempty"`
	RampPct int       `json:"rampPct,omitempty"`
}

// FlowVersions reads a flow's version setting and its log.
func (a *Admin) FlowVersions(ctx context.Context, flow string) (FlowVersions, error) {
	if err := a.need(OpFlowVersions); err != nil {
		return FlowVersions{}, err
	}
	v, err := versions.Read(ctx, a.eng.Backend(), flow)
	if err != nil {
		return FlowVersions{}, err
	}
	out := FlowVersions{Flow: v.Flow, Mode: string(v.Mode), Current: v.Current, Ramp: v.Ramp, RampPct: v.RampPct, Rev: v.Rev,
		Nodes: []Node{}, Log: []VersionChange{}}
	for _, n := range v.Nodes {
		out.Nodes = append(out.Nodes, nodeOf(n))
	}
	for _, c := range v.Log {
		out.Log = append(out.Log, VersionChange{At: c.At, By: c.By, Current: c.Current, Ramp: c.Ramp, RampPct: c.RampPct})
	}
	return out, nil
}

// VersionChangeRequest is a change of a flow's current version.
type VersionChangeRequest struct {
	// Mode is "set" (make Version current, manual mode), "ramp" (send Pct
	// percent of new store-pinned runs to Version) or "follow" (fleet mode).
	Mode    string `json:"mode"`
	Version int    `json:"version,omitempty"`
	Pct     int    `json:"pct,omitempty"`
}

// SetVersion changes a flow's current version; by names who, for the log.
func (a *Admin) SetVersion(ctx context.Context, flow string, s VersionChangeRequest, by string) error {
	if err := a.need(OpFlowVersions); err != nil {
		return err
	}
	switch s.Mode {
	case "set":
		return versions.SetCurrent(ctx, a.eng, flow, s.Version, by)
	case "ramp":
		return versions.Ramp(ctx, a.eng, flow, s.Version, s.Pct, by)
	case "follow":
		return versions.FollowFleet(ctx, a.eng, flow, by)
	}
	return fmt.Errorf("%w: a version change's mode is set, ramp or follow, not %q", workflow.ErrMisuse, s.Mode)
}

// Health is whether the backend answers, and the runs no body serves.
type Health struct {
	OK bool      `json:"ok"`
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
