// Package lookup has the questions about runs and nodes that more than one
// package of the engine asks a backend, so each is asked in one way.
package lookup

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// Run reads the run a ref names, for a look: by its id, or whoever holds the
// key now. A ref with neither is refused (ErrMisuse).
func Run(ctx context.Context, be backend.Backend, ref workflow.RunRef) (backend.RunRow, error) {
	if ref.ID == "" && (ref.Flow == "" || ref.Key == "") {
		return backend.RunRow{}, fmt.Errorf("%w: a ref names a run by its id, or by its flow and key", workflow.ErrMisuse)
	}
	return be.Get(ctx, ref)
}

// liveWindow is how recent a node's heartbeat must be for the versions it
// serves to count.
const liveWindow = time.Minute

// NeedLiveNode refuses (ErrMisuse) a version of a flow that no node seen in
// the last minute serves exactly. A flow's LiveWithin that is shorter counts
// instead. It does not know the bodies of the program that asks, which looks at
// those first.
func NeedLiveNode(ctx context.Context, be backend.Backend, flow string, version int) error {
	nodes, err := liveNodes(ctx, be, flow)
	if err != nil {
		return err
	}
	for _, n := range nodes {
		if slices.Contains(n.Versions(flow), version) {
			return nil
		}
	}
	return Unserved(flow, version, "in the last minute, or within a shorter LiveWithin,")
}

// Unserved is the refusal (ErrMisuse) of a version of a flow that neither the
// program that asks nor a live worker serves. seen says when a worker must have
// been seen to count as live: it follows "no worker seen".
func Unserved(flow string, version int, seen string) error {
	return fmt.Errorf("%w: this program has no body of flow %s version %d, and no worker seen %s serves it", workflow.ErrMisuse, flow, version, seen)
}

// liveNodes are the nodes of a flow seen within liveWindow, from the flow
// row, whose LiveWithin may be shorter, else from the node list.
func liveNodes(ctx context.Context, be backend.Backend, flow string) ([]backend.NodeInfo, error) {
	fv, err := backend.As[backend.FlowVersioner](be, backend.CapFlowVersions)
	if err != nil {
		nk, err := backend.As[backend.NodeKeeper](be, backend.CapNodes)
		if err != nil {
			return nil, nil // the backend lists no nodes
		}
		return nk.Nodes(ctx, liveWindow)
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
		if now.Sub(n.Seen) <= liveWindow {
			out = append(out, n)
		}
	}
	return out, nil
}
