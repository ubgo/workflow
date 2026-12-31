package versions

import (
	"context"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
)

// Program is what changes a version, in practice an *engine.Engine. The flows
// registered with it count as served, beside those of the running workers.
type Program interface {
	// Backend returns where the setting is kept.
	Backend() backend.Backend
	// Serves reports whether a body registered with the program can run a run of
	// the flow that is pinned to version pin: a body of that version, or one
	// that upgrades from it.
	Serves(flow string, pin int) bool
}

// Read returns how new runs of a flow get their version: the mode, the current
// version, a ramp, the workers that serve the flow, and the last changes. A flow
// that no worker ever served reads as an empty setting and is no error. It
// returns ErrUnsupported when the backend keeps no versions
// (backend.CapFlowVersions).
func Read(ctx context.Context, be backend.Backend, flow string) (backend.FlowVersions, error) {
	return flowVersion(ctx, be, backend.FlowVersionOp{Flow: flow})
}

func flowVersion(ctx context.Context, be backend.Backend, op backend.FlowVersionOp) (backend.FlowVersions, error) {
	fv, err := backend.As[backend.FlowVersioner](be, backend.CapFlowVersions)
	if err != nil {
		return backend.FlowVersions{}, err
	}
	return fv.FlowVersion(ctx, op)
}

// runnable refuses a version that no body here and no live node can run: a
// body of that version, or one that upgrades from it. The nodes of cur are the
// live ones by the flow's own LiveWithin.
func runnable(p Program, cur backend.FlowVersions, flow string, version int) error {
	if p.Serves(flow, version) {
		return nil
	}
	for _, n := range cur.Nodes {
		if _, ok := (backend.ServedFlow{Versions: n.Bodies[flow]}).Body(version); ok {
			return nil
		}
	}
	return lookup.Unserved(flow, version, "within the LiveWithin of the workers")
}
