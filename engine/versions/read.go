package versions

import (
	"context"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
)

// Host is whose bodies count beside those of the live nodes: an
// *engine.Engine.
type Host interface {
	// Backend is where the setting is kept.
	Backend() backend.Backend
	// Serves reports whether a body registered with the host runs a run of the
	// flow pinned to pin: one of that version, or one that upgrades from it.
	Serves(flow string, pin int) bool
}

// Read reads a flow's version setting and its log. It needs
// backend.CapFlowVersions.
func Read(ctx context.Context, h Host, flow string) (backend.FlowVersions, error) {
	return flowVersion(ctx, h.Backend(), backend.FlowVersionOp{Flow: flow})
}

func flowVersion(ctx context.Context, be backend.Backend, op backend.FlowVersionOp) (backend.FlowVersions, error) {
	fv, ok := be.(backend.FlowVersioner)
	if !ok || !backend.Has(be, backend.CapFlowVersions) {
		return backend.FlowVersions{}, backend.Unsupported(backend.CapFlowVersions)
	}
	return fv.FlowVersion(ctx, op)
}

// runnable refuses a version that no body here and no live node can run: a
// body of that version, or one that upgrades from it.
func runnable(ctx context.Context, h Host, cur backend.FlowVersions, flow string, version int) error {
	if h.Serves(flow, version) {
		return nil
	}
	for _, n := range cur.Nodes {
		if _, ok := (backend.ServedFlow{Versions: n.Bodies[flow]}).Body(version); ok {
			return nil
		}
	}
	return lookup.NeedLiveNode(ctx, h.Backend(), flow, version)
}
