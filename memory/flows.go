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
	mode    backend.VersionMode // see newFlowRow
	current int                 // the version of a new run that names none; 0: none yet
	ramp    int                 // the version some of them get instead; 0: none
	rampPct int                 // how many of a hundred
	rev     int64               // counts the changes of the setting
	log     []backend.VersionChange

	nodes      map[string]*nodeRow
	liveWithin time.Duration // how long after it was last seen a node counts as live; 0: always

	defaults map[int]backend.ServedVersion // by version
	since    map[int]time.Time             // when the worker whose defaults a version keeps started
}

// nodeRow is a node on a flow's row: when it was last seen, by the backend's
// clock, and what it serves of the flow.
type nodeRow struct {
	seen time.Time
	flow backend.ServedFlow
}

// newFlowRow is the row of a flow nobody served yet. Its mode is "" until a
// claim or an operator makes the flow: a heartbeat only keeps its node there.
func newFlowRow(mode backend.VersionMode) *flowRow {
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
func (b *Backend) makeFlow(name string, mode backend.VersionMode) *flowRow {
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
	mode := backend.ModeFleet
	if req.Manual {
		mode = backend.ModeSet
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
	if row.mode != backend.ModeFleet && row.current != 0 { // a row born in manual mode still gets its first current version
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

// live reports whether a node of the row was seen within the flow's window.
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

// FlowVersion implements backend.FlowVersioner: it reads a flow's version
// setting or, with Change, writes it. A Change under a Rev that is not the
// row's is ErrLeaseLost: read again, and decide again.
func (b *Backend) FlowVersion(_ context.Context, op backend.FlowVersionOp) (backend.FlowVersions, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	row := b.flow(op.Flow)
	if row == nil && !op.Change { // a read stores nothing: the first claim makes the row, in the mode it asks for
		return backend.FlowVersions{Flow: op.Flow, Mode: backend.ModeFleet}, nil
	}
	if op.Change {
		if row == nil && op.Rev != 0 || row != nil && op.Rev != row.rev { // refused before the row is made
			return backend.FlowVersions{}, fmt.Errorf("%w: flow %s changed since revision %d", journal.ErrLeaseLost, op.Flow, op.Rev)
		}
		row = b.makeFlow(op.Flow, backend.ModeFleet)
		row.mode, row.ramp, row.rampPct = op.Mode, op.Ramp, op.RampPct
		if op.Mode != backend.ModeFleet {
			row.current = op.Current
		} else if v := backend.FleetVersion(row.serving(b.clock.Now())); v != 0 { // 0: the nodes share none, and it stays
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

// versionsOf is the answer of FlowVersion, with the nodes that are live now.
func (b *Backend) versionsOf(flow string, row *flowRow) backend.FlowVersions {
	out := backend.FlowVersions{
		Flow:    flow,
		Mode:    row.mode,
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

// Versions implements backend.Backend: for each flow and pinned version, in
// that order, how many runs have not ended, and whether a live node serves the
// version.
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
		if b.runnable(st, now) && (c.OldestDue.IsZero() || b.dueSince(st).Before(c.OldestDue)) {
			c.OldestDue = b.dueSince(st)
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

// Live implements backend.Lister: the first n runs, by run id, of a flow's
// version that have not ended.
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
	return out[:min(backend.UpTo(n), len(out))], nil
}

// Done implements backend.Lister: up to n done runs of a flow's version, the
// last ended first.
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
	return out[:min(backend.UpTo(n), len(out))], nil
}

// Heartbeat implements backend.NodeKeeper: it notes that the node lives and
// what it serves. The current version of a flow moves only at the next claim.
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

// Leave implements backend.NodeKeeper: it forgets a node, which then holds no
// flow's version back. An unknown one is no error.
func (b *Backend) Leave(_ context.Context, node string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, row := range b.flows {
		delete(row.nodes, node)
	}
	return nil
}

// Nodes implements backend.NodeKeeper: the nodes seen within the window, by
// name, each with the flows it was seen on.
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
