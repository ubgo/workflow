package admin

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/versions"
)

// VersionCount is how many live runs of a flow are pinned to one version,
// and whether a body serves them.
type VersionCount struct {
	Flow      string    `json:"flow"`               // the flow
	Pin       int       `json:"pin"`                // the version
	Runs      int       `json:"runs"`               // how many have not ended, failed and changed ones too
	Served    bool      `json:"served"`             // a live worker has a body for it; without one its runs wait
	OldestDue time.Time `json:"oldestDue,omitzero"` // since when its oldest due run waits; zero: none is due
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
		return cmp.Or(cmp.Compare(x.Flow, y.Flow), cmp.Compare(x.Pin, y.Pin))
	})
	return out
}

// FlowVersions is a flow's version setting, its live nodes and its log.
type FlowVersions struct {
	Flow    string          `json:"flow"`              // the flow
	Mode    string          `json:"mode"`              // "fleet" or "set"
	Current int             `json:"current"`           // the version a new run gets when its caller names none
	Ramp    int             `json:"ramp,omitempty"`    // the version that gets a share of the new runs; 0: no ramp
	RampPct int             `json:"rampPct,omitempty"` // that share, in percent
	Rev     int64           `json:"rev"`               // goes up with each change
	Nodes   []Node          `json:"nodes"`             // the workers that serve the flow; never nil
	Log     []VersionChange `json:"log"`               // the changes; never nil
}

// VersionChange is one entry of a flow's version log: the setting after a change.
type VersionChange struct {
	At      time.Time `json:"at"`                // when
	By      string    `json:"by,omitempty"`      // who, as Auth.Name says; "fleet" for a change the workers made
	Current int       `json:"current"`           // the current version from then on
	Ramp    int       `json:"ramp,omitempty"`    // the version of the ramp from then on; 0: none
	RampPct int       `json:"rampPct,omitempty"` // its share, in percent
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
	Version int    `json:"version,omitempty"` // for "set" and "ramp": a version that a live worker serves
	Pct     int    `json:"pct,omitempty"`     // for "ramp": 0 to 100; 0 ends the ramp
}

// SetVersion changes which version of a flow new runs get; by names who did it,
// for the log. Runs that exist keep theirs: see Move. A version that no live
// worker serves is refused with workflow.ErrMisuse.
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
