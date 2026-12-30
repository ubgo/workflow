package memory

import (
	"context"
	"sort"
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

// newFlowRow is the row of a flow nobody served yet. Its mode is "" until a
// claim or an operator makes the flow: a heartbeat only keeps its node there.
func newFlowRow(mode string) *flowRow {
	return &flowRow{mode: mode, nodes: map[string]*nodeRow{}, defaults: map[int]backend.ServedVersion{}, since: map[int]time.Time{}}
}

// flow is a flow's row; nil for one that has no more than heartbeats.
func (b *Backend) flow(name string) *flowRow {
	if row := b.flows[name]; row != nil && row.mode != "" {
		return row
	}
	return nil
}

// makeFlow is a flow's row, made in mode when the flow has none.
func (b *Backend) makeFlow(name, mode string) *flowRow {
	row := b.flows[name]
	if row == nil {
		row = newFlowRow(mode)
		b.flows[name] = row
	}
	if row.mode == "" {
		row.mode = mode
	}
	return row
}

// Heartbeat implements backend.NodeKeeper.
func (b *Backend) Heartbeat(_ context.Context, n backend.NodeInfo) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	for name, f := range servedBy(n) {
		row := b.flows[name]
		if row == nil {
			row = newFlowRow("")
			b.flows[name] = row
		}
		row.nodes[n.Node] = &nodeRow{seen: now, flow: clone(f)}
	}
	return nil
}

// Leave implements backend.NodeKeeper.
func (b *Backend) Leave(_ context.Context, node string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, row := range b.flows {
		delete(row.nodes, node)
	}
	return nil
}

// Nodes implements backend.NodeKeeper.
func (b *Backend) Nodes(_ context.Context, within time.Duration) ([]backend.NodeInfo, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	at := map[string]*backend.NodeInfo{}
	for name, row := range b.flows {
		for id, n := range row.nodes {
			if now.Sub(n.seen) > within {
				continue
			}
			if at[id] == nil {
				at[id] = &backend.NodeInfo{Node: id, Flows: map[string][]int{}, Bodies: map[string][]backend.ServedVersion{}}
			}
			at[id].Bodies[name] = clone(n.flow.Versions)
			for _, v := range n.flow.Versions {
				at[id].Flows[name] = append(at[id].Flows[name], v.Version)
			}
			if n.seen.After(at[id].Seen) {
				at[id].Seen = n.seen
			}
		}
	}
	out := make([]backend.NodeInfo, 0, len(at))
	for _, n := range at {
		out = append(out, *n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Node < out[j].Node })
	return out, nil
}

// servedBy is what a node says it serves: the bodies it declares, and of a flow
// it declares none of the versions alone.
func servedBy(n backend.NodeInfo) map[string]backend.ServedFlow {
	out := map[string]backend.ServedFlow{}
	for name, vs := range n.Flows {
		var f backend.ServedFlow
		for _, v := range vs {
			f.Versions = append(f.Versions, backend.ServedVersion{Version: v})
		}
		out[name] = f
	}
	for name, vs := range n.Bodies {
		out[name] = backend.ServedFlow{Versions: vs}
	}
	return out
}
