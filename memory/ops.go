package memory

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// Move implements engine.Mover.
func (b *Backend) Move(_ context.Context, id workflow.RunID, version int) error {
	return b.locked(func() error { return b.move(id, version) })
}

func (b *Backend) move(id workflow.RunID, version int) error {
	st := b.runs[id]
	switch {
	case st == nil:
		return fmt.Errorf("%w: run %s", journal.ErrNotFound, id)
	case st.Status.Ended():
		return fmt.Errorf("%w: run %s", journal.ErrRunEnded, id)
	}
	st.Pin = version
	return nil
}

// MoveMatching implements engine.BulkMover.
func (b *Backend) MoveMatching(_ context.Context, f engine.MoveFilter, version, n int) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	moved := 0
	for _, id := range b.sortedIDs() {
		st := b.runs[id]
		if moved == n || st.Flow != f.Flow || st.Pin != f.Pin || st.Status.Ended() || f.NoRecords && len(st.Calls) > 0 {
			continue
		}
		if err := b.move(id, version); err != nil {
			return moved, err
		}
		moved++
	}
	return moved, nil
}

func (b *Backend) sortedIDs() []workflow.RunID {
	ids := make([]workflow.RunID, 0, len(b.runs))
	for id := range b.runs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// Query implements engine.Querier.
func (b *Backend) Query(_ context.Context, q engine.RunQuery) (engine.RunPage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.query(q), nil
}

func (b *Backend) query(q engine.RunQuery) engine.RunPage {
	var page engine.RunPage
	for _, id := range b.sortedIDs() {
		st := b.runs[id]
		if id <= q.After || !matches(st, q) {
			continue
		}
		if q.Limit > 0 && len(page.Runs) == q.Limit {
			page.Next = page.Runs[len(page.Runs)-1].ID
			break
		}
		page.Runs = append(page.Runs, b.row(st))
	}
	return page
}

func matches(st *journal.RunState, q engine.RunQuery) bool {
	if q.Flow != "" && st.Flow != q.Flow || len(q.Statuses) > 0 && !slices.Contains(q.Statuses, st.Status) {
		return false
	}
	if !q.EndedBefore.IsZero() && (st.Ended.IsZero() || !st.Ended.Before(q.EndedBefore)) {
		return false
	}
	for k, v := range q.Labels {
		if st.Labels[k] != v {
			return false
		}
	}
	return true
}

// CancelMatching implements engine.Querier.
func (b *Backend) CancelMatching(ctx context.Context, q engine.RunQuery) (int, []journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, limit := 0, q.Limit
	q.Limit = 0 // the limit counts the runs it cancels, not the ones it passes over
	var changes []journal.Change
	for _, r := range b.query(q).Runs {
		if limit > 0 && n == limit {
			break
		}
		if r.Status.Ended() || r.Status == journal.RunRunning && r.CancelAsked {
			continue
		}
		cs, err := b.store.Cancel(ctx, r.ID, b.clock.Now())
		if err != nil {
			return n, changes, err
		}
		n, changes = n+1, append(changes, cs...)
	}
	return n, changes, nil
}

// SetPaused implements engine.Pauser.
func (b *Backend) SetPaused(_ context.Context, t engine.PauseTarget, paused bool) error {
	return b.locked(func() error {
		if paused {
			b.paused[t] = true
		} else {
			delete(b.paused, t)
		}
		return nil
	})
}

// Paused implements engine.Pauser.
func (b *Backend) Paused(context.Context) ([]engine.PauseTarget, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []engine.PauseTarget
	for t := range b.paused {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Flow+"\x00"+out[i].Queue < out[j].Flow+"\x00"+out[j].Queue })
	return out, nil
}

// Prune implements engine.Pruner. A kept key keeps its final status.
func (b *Backend) Prune(_ context.Context, req engine.PruneRequest) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	pruned, before, n := 0, req.Before, req.N
	for _, id := range b.sortedIDs() {
		st := b.runs[id]
		if pruned == n || !st.Status.Ended() || st.Ended.IsZero() || !st.Ended.Before(before) || b.needed(st, before) {
			continue
		}
		if m := b.meta[id]; m.keepKey || m.library {
			b.pruned[id] = st.Status
		} else if st.Key != "" && b.keys[keyOf(st.Flow, st.Key)] == id {
			delete(b.keys, keyOf(st.Flow, st.Key))
		}
		delete(b.runs, id)
		b.pruneGroups(id)
		delete(b.meta, id)
		pruned++
	}
	return pruned, nil
}

// needed reports whether a child's parent may still ask for it: the parent
// exists and is live, or ended at or after the cut-off, so it is not pruned
// before its child.
func (b *Backend) needed(st *journal.RunState, before time.Time) bool {
	if st.Parent == nil {
		return false
	}
	p := b.runs[st.Parent.Run]
	return p != nil && (!p.Status.Ended() || p.Ended.IsZero() || !p.Ended.Before(before))
}

// FlowVersion implements engine.FlowVersioner.
func (b *Backend) FlowVersion(_ context.Context, op engine.FlowVersionOp) (engine.FlowVersions, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	row := b.flows[op.Flow]
	if row == nil {
		row = &flowRow{mode: "fleet", nodes: map[string]*nodeRow{}, defaults: map[int]engine.ServedVersion{}, since: map[int]time.Time{}}
		b.flows[op.Flow] = row
	}
	if op.Change {
		if op.Rev != row.rev {
			return engine.FlowVersions{}, fmt.Errorf("%w: flow %s changed since revision %d", journal.ErrLeaseLost, op.Flow, op.Rev)
		}
		row.mode, row.ramp, row.rampPct = op.Mode, op.Ramp, op.RampPct
		if op.Mode == "fleet" {
			row.current = row.fleetVersion(b.clock.Now())
		} else {
			row.current = op.Current
		}
		row.rev++
		row.log = appendLog(row.log, engine.VersionChange{At: b.clock.Now(), By: op.By, Reason: op.Reason, Current: row.current, Ramp: op.Ramp, RampPct: op.RampPct})
	}
	return b.versionsOf(op.Flow, row), nil
}

func (b *Backend) versionsOf(flow string, row *flowRow) engine.FlowVersions {
	out := engine.FlowVersions{Flow: flow, Mode: row.mode, Current: row.current, Ramp: row.ramp, RampPct: row.rampPct, Rev: row.rev, Log: slices.Clone(row.log)}
	now := b.clock.Now()
	for id, n := range row.nodes {
		if !row.live(n, now) {
			continue
		}
		info := engine.NodeInfo{Node: id, Seen: n.seen, Flows: map[string][]int{}}
		for _, v := range n.flow.Versions {
			info.Flows[flow] = append(info.Flows[flow], v.Version)
		}
		out.Nodes = append(out.Nodes, info)
	}
	sort.Slice(out.Nodes, func(i, j int) bool { return out.Nodes[i].Node < out.Nodes[j].Node })
	return out
}
