package versions

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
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
	return OnLiveNode(ctx, h.Backend(), flow, version)
}

// liveNodeWindow is how recent a node's heartbeat must be for OnLiveNode to
// count the versions it serves.
const liveNodeWindow = time.Minute

// OnLiveNode refuses (ErrMisuse) a version of a flow that no node live within
// the last minute serves exactly. What the caller's own program serves is the
// caller's to know: it asks here when it has no body of that version.
func OnLiveNode(ctx context.Context, be backend.Backend, flow string, version int) error {
	nodes, err := liveNodes(ctx, be, flow)
	if err != nil {
		return err
	}
	for _, n := range nodes {
		if slices.Contains(n.Flows[flow], version) {
			return nil
		}
	}
	return fmt.Errorf("%w: no body of flow %s version %d is registered here or served by a live node", workflow.ErrMisuse, flow, version)
}

// liveNodes are the nodes of a flow seen within liveNodeWindow, from the flow
// row, whose LiveWithin may be shorter, else from the node list.
func liveNodes(ctx context.Context, be backend.Backend, flow string) ([]backend.NodeInfo, error) {
	fv, ok := be.(backend.FlowVersioner)
	if !ok || !backend.Has(be, backend.CapFlowVersions) {
		if nk, ok := be.(backend.NodeKeeper); ok && backend.Has(be, backend.CapNodes) {
			return nk.Nodes(ctx, liveNodeWindow)
		}
		return nil, nil
	}
	v, err := fv.FlowVersion(ctx, backend.FlowVersionOp{Flow: flow})
	if err != nil {
		return nil, err
	}
	now, err := be.Now(ctx)
	if err != nil {
		return nil, fmt.Errorf("the backend's clock: %w", err)
	}
	var out []backend.NodeInfo
	for _, n := range v.Nodes {
		if now.Sub(n.Seen) <= liveNodeWindow {
			out = append(out, n)
		}
	}
	return out, nil
}
