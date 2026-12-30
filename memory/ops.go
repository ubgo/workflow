package memory

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Move implements backend.Mover.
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
	b.meta[id].namedGen = 0
	b.meta[id].unblock() // the body of the new version may name other keys, or none
	return nil
}

// MoveMatching implements backend.BulkMover.
func (b *Backend) MoveMatching(_ context.Context, f backend.MoveFilter, version, n int) (int, error) {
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

// Query implements backend.Querier.
func (b *Backend) Query(_ context.Context, q backend.RunQuery) (backend.RunPage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.query(q), nil
}

func (b *Backend) query(q backend.RunQuery) backend.RunPage {
	var page backend.RunPage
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

func matches(st *journal.RunState, q backend.RunQuery) bool {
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

// CancelMatching implements backend.Querier. Only a run it cancels counts
// toward the limit, so 0 means that nothing is left to cancel. Each run is
// judged as it is when its turn comes: a cancel before it may have ended it.
func (b *Backend) CancelMatching(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	var changes []journal.Change
	for _, id := range b.sortedIDs() {
		st := b.runs[id]
		if q.Limit > 0 && n == q.Limit {
			break
		}
		if id <= q.After || !matches(st, q) || st.Status.Ended() || st.CancelAsked && !b.leaseOver(id) {
			continue
		}
		cs, err := b.store.Cancel(ctx, id, b.clock.Now(), b.leaseOver(id))
		if err != nil {
			return n, clone(changes), err
		}
		n, changes = n+1, append(changes, cs...)
	}
	return n, clone(changes), nil
}

// SetPaused implements backend.Pauser.
func (b *Backend) SetPaused(_ context.Context, t backend.PauseTarget, paused bool) error {
	return b.locked(func() error {
		if paused {
			b.paused[t] = true
		} else {
			delete(b.paused, t)
		}
		return nil
	})
}

// Paused implements backend.Pauser.
func (b *Backend) Paused(context.Context) ([]backend.PauseTarget, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []backend.PauseTarget
	for t := range b.paused {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Flow+"\x00"+out[i].Queue < out[j].Flow+"\x00"+out[j].Queue })
	return out, nil
}

// Prune implements backend.Pruner. A kept key keeps its final status and what
// tells a repeat of its start from another request, until KeysBefore. It goes
// over the runs again while a parent it deleted freed its children.
func (b *Backend) Prune(_ context.Context, req backend.PruneRequest) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := b.pruneOld(req); err != nil {
		return 0, err
	}
	pruned := 0
	for more := true; more && pruned < req.N; {
		more = false
		for _, id := range b.sortedIDs() {
			if pruned < req.N && b.mayGo(b.runs[id], req.Before) {
				b.drop(b.runs[id])
				pruned, more = pruned+1, true
			}
		}
	}
	if !req.KeysBefore.IsZero() {
		b.forgetKeys(req.KeysBefore)
	}
	return pruned, nil
}

// mayGo reports whether a run ended before the time and no parent is left
// that may ask for it again.
func (b *Backend) mayGo(st *journal.RunState, before time.Time) bool {
	return st.Status.Ended() && !st.Ended.IsZero() && st.Ended.Before(before) && (st.Parent == nil || !b.names(st.Parent.Run, st.Run))
}

// drop deletes a run, but what its kept key still says of it.
func (b *Backend) drop(st *journal.RunState) {
	id, m := st.Run, b.meta[st.Run]
	b.makerGone(id, st.Ended)
	if m.keepKey || m.library {
		p := prunedRun{flow: st.Flow, key: st.Key, inputFP: st.StartFP, status: st.Status, madeBy: m.madeBy, ended: st.Ended}
		if m.keyUntil.After(p.ended) {
			p.ended = m.keyUntil
		}
		b.pruned[id] = p
	} else if st.Key != "" && b.keys[keyOf(st.Flow, st.Key)] == id {
		delete(b.keys, keyOf(st.Flow, st.Key))
	}
	delete(b.runs, id)
	if st.LetGo {
		for _, kid := range b.runs {
			if kid.Parent != nil && kid.Parent.Run == id {
				kid.LetGo = true
			}
		}
	}
	b.pruneGroups(id)
	delete(b.meta, id)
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
		row.mode, row.ramp, row.rampPct = op.Mode, op.Ramp, op.RampPct
		if op.Mode != "fleet" {
			row.current = op.Current
		} else if v := row.fleetVersion(b.clock.Now()); v != 0 { // no version every live node serves: it stays (4.9 point 7)
			row.current = v
		}
		row.rev++
		row.log = appendLog(row.log, backend.VersionChange{At: b.clock.Now(), By: op.By, Reason: op.Reason, Current: row.current, Ramp: op.Ramp, RampPct: op.RampPct})
	}
	return b.versionsOf(op.Flow, row), nil
}

func (b *Backend) versionsOf(flow string, row *flowRow) backend.FlowVersions {
	out := backend.FlowVersions{Flow: flow, Mode: row.mode, Current: row.current, Ramp: row.ramp, RampPct: row.rampPct, Rev: row.rev, Log: slices.Clone(row.log)}
	now := b.clock.Now()
	for id, n := range row.nodes {
		if !row.live(n, now) {
			continue
		}
		info := backend.NodeInfo{Node: id, Seen: n.seen, Flows: map[string][]int{}, Bodies: map[string][]backend.ServedVersion{flow: clone(n.flow.Versions)}}
		for _, v := range n.flow.Versions {
			info.Flows[flow] = append(info.Flows[flow], v.Version)
		}
		out.Nodes = append(out.Nodes, info)
	}
	sort.Slice(out.Nodes, func(i, j int) bool { return out.Nodes[i].Node < out.Nodes[j].Node })
	return out
}
