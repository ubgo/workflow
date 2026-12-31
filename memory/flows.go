package memory

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// flowRow is what the backend keeps about one flow: the nodes that serve it,
// its version setting and the defaults of each version.
type flowRow struct {
	mode       string // "fleet" (the default) or "set"; see newFlowRow
	current    int
	ramp       int
	rampPct    int
	rev        int64
	nodes      map[string]*nodeRow
	defaults   map[int]backend.ServedVersion
	since      map[int]time.Time // when the worker whose defaults a version keeps started
	liveWithin time.Duration
	log        []backend.VersionChange
}

type nodeRow struct {
	seen time.Time
	flow backend.ServedFlow
}

// newFlowRow is the row of a flow nobody served yet. Its mode is "" until a
// claim or an operator makes the flow: a heartbeat only keeps its node there.
func newFlowRow(mode string) *flowRow {
	return &flowRow{
		mode:     mode,
		nodes:    map[string]*nodeRow{},
		defaults: map[int]backend.ServedVersion{},
		since:    map[int]time.Time{},
	}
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

// serve records a node's claim on a flow's row and, in fleet mode, moves
// the current version to the highest one every live node serves.
func (b *Backend) serve(name string, f backend.ServedFlow, req backend.ClaimRequest, now time.Time) {
	mode := "fleet"
	if req.Manual {
		mode = "set"
	}
	row := b.makeFlow(name, mode)
	if req.LiveWithin > 0 {
		row.liveWithin = req.LiveWithin
	}
	f = clone(f)
	row.nodes[req.Node] = &nodeRow{seen: now, flow: f}
	for _, v := range f.Versions {
		if at, ok := row.since[v.Version]; !ok || f.Since.After(at) { // a claim never brings back a version's older defaults
			row.defaults[v.Version] = v
			row.since[v.Version] = f.Since
		}
	}
	if row.mode != "fleet" && row.current != 0 { // a row born in manual mode still gets its first current version
		return
	}
	if v := backend.FleetVersion(row.serving(now)); v != 0 && v != row.current {
		row.current = v
		row.rev++
		row.log = backend.LogVersion(row.log, backend.VersionChange{At: now, By: "fleet", Current: v})
	}
}

// serving is what each node that is live on the flow serves of it.
func (row *flowRow) serving(now time.Time) []backend.ServedFlow {
	var out []backend.ServedFlow
	for _, n := range row.nodes {
		if row.live(n, now) {
			out = append(out, n.flow)
		}
	}
	return out
}

func (row *flowRow) live(n *nodeRow, now time.Time) bool {
	return backend.LiveNode(n.seen, now, row.liveWithin)
}

// versionFor is the version the row gives a new run that names none.
func (row *flowRow) versionFor(id workflow.RunID) int {
	return backend.FlowVersions{Current: row.current, Ramp: row.ramp, RampPct: row.rampPct}.VersionFor(id)
}

// seen refreshes a node's time on a flow's row (a renewal).
func (b *Backend) seen(flow, node string) {
	if row := b.flows[flow]; row != nil {
		if n := row.nodes[node]; n != nil {
			n.seen = b.clock.Now()
		}
	}
}

// FlowVersion implements backend.FlowVersioner.
func (b *Backend) FlowVersion(_ context.Context, op backend.FlowVersionOp) (backend.FlowVersions, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	row := b.flow(op.Flow)
	if row == nil && !op.Change { // a read stores nothing: the first claim makes the row, in the mode it asks for
		return backend.FlowVersions{Flow: op.Flow, Mode: "fleet"}, nil
	}
	if row == nil {
		row = b.makeFlow(op.Flow, "fleet")
	}
	if op.Change {
		if op.Rev != row.rev {
			return backend.FlowVersions{}, fmt.Errorf("%w: flow %s changed since revision %d", journal.ErrLeaseLost, op.Flow, op.Rev)
		}
		row.mode, row.ramp, row.rampPct = string(op.Mode), op.Ramp, op.RampPct
		if op.Mode != "fleet" {
			row.current = op.Current
		} else if v := backend.FleetVersion(row.serving(b.clock.Now())); v != 0 { // no version every live node serves: it stays (4.9 point 7)
			row.current = v
		}
		row.rev++
		row.log = backend.LogVersion(row.log, backend.VersionChange{
			At:      b.clock.Now(),
			By:      op.By,
			Reason:  op.Reason,
			Current: row.current,
			Ramp:    op.Ramp,
			RampPct: op.RampPct,
		})
	}
	return b.versionsOf(op.Flow, row), nil
}

func (b *Backend) versionsOf(flow string, row *flowRow) backend.FlowVersions {
	out := backend.FlowVersions{
		Flow:    flow,
		Mode:    backend.VersionMode(row.mode),
		Current: row.current,
		Ramp:    row.ramp,
		RampPct: row.rampPct,
		Rev:     row.rev,
		Log:     slices.Clone(row.log),
	}
	now := b.clock.Now()
	for id, n := range row.nodes {
		if !row.live(n, now) {
			continue
		}
		out.Nodes = append(out.Nodes, backend.NodeInfo{
			Node:   id,
			Seen:   n.seen,
			Bodies: map[string][]backend.ServedVersion{flow: clone(n.flow.Versions)},
		})
	}
	slices.SortFunc(out.Nodes, byNode)
	return out
}

// Versions implements backend.Backend.
func (b *Backend) Versions(context.Context) ([]backend.VersionCount, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	type version struct {
		flow string
		pin  int
	}
	counts := map[version]*backend.VersionCount{}
	for _, st := range b.runs {
		if st.Status.Ended() {
			continue
		}
		k := version{st.Flow, st.Pin}
		c := counts[k]
		if c == nil {
			c = &backend.VersionCount{Flow: st.Flow, Pin: st.Pin, Served: b.served(st.Flow, st.Pin, now)}
			counts[k] = c
		}
		c.Runs++
		switch st.Status {
		case journal.RunFailed:
			c.Failed++
		case journal.RunChanged:
			c.Changed++
		}
		if b.runnable(st, now) && (c.OldestDue.IsZero() || st.DueAt.Before(c.OldestDue)) {
			c.OldestDue = st.DueAt
		}
	}
	out := make([]backend.VersionCount, 0, len(counts))
	for _, c := range counts {
		out = append(out, *c)
	}
	slices.SortFunc(out, func(x, y backend.VersionCount) int {
		return cmp.Or(cmp.Compare(x.Flow, y.Flow), cmp.Compare(x.Pin, y.Pin))
	})
	return out, nil
}

// served reports whether a live node has a body for the pin.
func (b *Backend) served(flow string, pin int, now time.Time) bool {
	row := b.flow(flow)
	if row == nil {
		return false
	}
	for _, n := range row.nodes {
		if _, ok := n.flow.Body(pin); ok && row.live(n, now) {
			return true
		}
	}
	return false
}

// Live implements backend.Lister.
func (b *Backend) Live(_ context.Context, flow string, pin, n int) ([]workflow.RunID, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []workflow.RunID
	for id, st := range b.runs {
		if st.Flow == flow && st.Pin == pin && !st.Status.Ended() {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	if len(out) > n {
		out = out[:n]
	}
	return out, nil
}

// Done implements backend.Lister.
func (b *Backend) Done(_ context.Context, flow string, pin, n int) ([]workflow.RunID, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []workflow.RunID
	for id, st := range b.runs {
		if st.Flow == flow && st.Pin == pin && st.Status == journal.RunDone {
			out = append(out, id)
		}
	}
	slices.SortFunc(out, func(x, y workflow.RunID) int {
		return cmp.Or(b.runs[y].Ended.Compare(b.runs[x].Ended), cmp.Compare(x, y))
	})
	return out[:min(len(out), max(n, 0))], nil
}

// Heartbeat implements backend.NodeKeeper.
func (b *Backend) Heartbeat(_ context.Context, n backend.NodeInfo) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	for name, vs := range n.Bodies {
		row := b.flows[name]
		if row == nil {
			row = newFlowRow("")
			b.flows[name] = row
		}
		row.nodes[n.Node] = &nodeRow{seen: now, flow: backend.ServedFlow{Versions: clone(vs)}}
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
				at[id] = &backend.NodeInfo{Node: id, Bodies: map[string][]backend.ServedVersion{}}
			}
			at[id].Bodies[name] = clone(n.flow.Versions)
			if n.seen.After(at[id].Seen) {
				at[id].Seen = n.seen
			}
		}
	}
	out := make([]backend.NodeInfo, 0, len(at))
	for _, n := range at {
		out = append(out, *n)
	}
	slices.SortFunc(out, byNode)
	return out, nil
}

// byNode orders nodes by their name.
func byNode(x, y backend.NodeInfo) int { return cmp.Compare(x.Node, y.Node) }
