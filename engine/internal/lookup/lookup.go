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

// liveWindow is how recent a node's heartbeat must be for the versions it serves
// to count on a backend that lists nodes and keeps no versions of flows. Such a
// backend does not know the LiveWithin of a flow's workers.
const liveWindow = time.Minute

// NeedLiveNode refuses (ErrMisuse) a version of a flow that no live node serves
// exactly. It does not know the bodies of the program that asks, which looks at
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
	return Unserved(flow, version)
}

// Unserved is the refusal (ErrMisuse) of a version of a flow that neither the
// program that asks nor a running worker serves.
func Unserved(flow string, version int) error {
	return fmt.Errorf("%w: this program has no body of flow %s version %d, and no running worker serves it", workflow.ErrMisuse, flow, version)
}

// liveNodes are the live nodes of a flow: those the flow row has, which go by the
// LiveWithin of the flow's workers, else those of the node list.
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
	return v.Nodes, err
}
