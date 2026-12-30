package memory

import (
	"cmp"
	"context"
	"slices"
	"sort"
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

// maxLog is how many version changes a flow keeps.
const maxLog = 100

// Claim implements backend.Backend.
func (b *Backend) Claim(ctx context.Context, req backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	for name, f := range req.Flows {
		b.serve(name, f, req, now)
	}
	changes, err := b.endDead(ctx, now)
	if err != nil || req.Max <= 0 {
		return nil, clone(changes), err
	}
	var out []backend.Claimed
	for _, st := range b.due(req, now) {
		if len(out) == req.Max {
			break
		}
		c, ok, err := b.take(ctx, st, req, now)
		if err != nil {
			return out, clone(changes), err
		}
		if ok {
			out = append(out, c)
		}
		changes = append(changes, c.Begun.Changes...)
	}
	return out, clone(changes), nil
}

// maxDead is how many dead workers' cancelled runs one claim ends (design 6.5).
const maxDead = 16

// endDead ends every run that was asked to cancel and whose worker died before
// it saw that. It needs no body, so any claim does it, whatever the worker
// serves and whatever is paused: a parent may wait for the end. One claim ends at
// most maxDead, those whose lease ran out first.
func (b *Backend) endDead(ctx context.Context, now time.Time) ([]journal.Change, error) {
	var dead []journal.RunID
	for id, st := range b.runs {
		if st.CancelAsked && b.leaseOver(id) {
			dead = append(dead, id)
		}
	}
	slices.SortFunc(dead, func(x, y journal.RunID) int {
		return cmp.Or(b.meta[x].leaseEnd.Compare(b.meta[y].leaseEnd), cmp.Compare(x, y))
	})
	dead = dead[:min(len(dead), maxDead)]
	var changes []journal.Change
	for _, id := range dead {
		if !b.leaseOver(id) { // an end before it ended this one
			continue
		}
		cs, err := b.store.Cancel(ctx, id, now, true)
		if err != nil {
			return changes, err
		}
		changes = append(changes, cs...)
	}
	return changes, nil
}

// due are the runs a claim may take, by priority, then by how long each has been
// due, or, while its key is still full, since when it may ask again. Runs due at
// the same instant, which a fake clock makes, go in the order they were made.
func (b *Backend) due(req backend.ClaimRequest, now time.Time) []*journal.RunState {
	var out []*journal.RunState
	since := map[workflow.RunID]time.Time{}
	waits := b.waiters(now)
	for id, st := range b.runs {
		f, ok := req.Flows[st.Flow]
		if !ok || !b.runnable(st, now) || !holds(req.Holds, st) {
			continue
		}
		m := b.meta[id]
		if _, ok := f.Body(st.Pin); !ok || b.paused[backend.PauseTarget{Flow: st.Flow}] || b.paused[backend.PauseTarget{Queue: m.queue}] {
			continue
		}
		if len(req.Queues) > 0 && !slices.Contains(req.Queues, m.queue) {
			continue
		}
		waiting, asks := waits(id)
		if waiting {
			continue
		}
		since[id] = b.dueSince(st)
		if asks.After(since[id]) { // at its old place it would come before the others at every recheck
			since[id] = asks
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool {
		x, y := b.meta[out[i].Run], b.meta[out[j].Run]
		if x.priority != y.priority {
			return x.priority > y.priority
		}
		if dx, dy := since[out[i].Run], since[out[j].Run]; !dx.Equal(dy) {
			return dx.Before(dy)
		}
		return x.seq < y.seq
	})
	return out
}

// dueSince is when a runnable run became due: its due time, or the end of its
// dead worker's lease.
func (b *Backend) dueSince(st *journal.RunState) time.Time {
	if st.Status == journal.RunRunning {
		return b.meta[st.Run].leaseEnd
	}
	return st.DueAt
}

// runnable reports whether a claim may take the run now: due and not held by
// an operator, whose lease leaves the due time as it was, or running under a
// lease that ended.
func (b *Backend) runnable(st *journal.RunState, now time.Time) bool {
	switch st.Status {
	case journal.RunQueued:
		return !st.DueAt.After(now) && !b.operatorHolds(st)
	case journal.RunWaiting:
		return !st.DueAt.IsZero() && !st.DueAt.After(now) && !b.operatorHolds(st)
	case journal.RunRunning:
		return b.leaseOver(st.Run)
	}
	return false
}

// holds reports whether a worker holding these values can work on the run:
// its key hash scheme and every key it was given back for.
func holds(have []string, st *journal.RunState) bool {
	if scheme := st.KeyHash; scheme != "" && scheme != "sha256" {
		if !slices.Contains(have, "hash:"+scheme[len("hmac-sha256/"):]) {
			return false
		}
	}
	for _, n := range st.NeedsKey {
		if !slices.Contains(have, n) {
			return false
		}
	}
	return true
}

// take leases one run to the claiming worker.
func (b *Backend) take(ctx context.Context, st *journal.RunState, req backend.ClaimRequest, now time.Time) (backend.Claimed, bool, error) {
	f := req.Flows[st.Flow]
	body, _ := f.Body(st.Pin)
	up := 0
	for _, v := range f.Versions {
		if v.Version == body {
			up = v.UpgradeFrom
		}
	}
	m := b.meta[st.Run]
	offered := "" // what a dead worker's claim took is the next waiter's: a run that kills each worker keeps no slot from the others
	if st.Status != journal.RunRunning && b.offers(m.blocked, now)[st.Run] {
		offered = m.blocked
	}
	bg, err := b.store.Begin(ctx, journal.BeginRequest{Run: st.Run, Flow: st.Flow, Version: body, UpgradeFrom: up, Input: st.StartInput,
		InputFP: st.StartFP, Dry: st.Dry, Now: now})
	if err != nil || bg.Lease == (journal.Lease{}) { // refused, or ended by the claim itself: its changes say so
		return backend.Claimed{Begun: bg}, false, err
	}
	m.leaseEnd, m.node, m.blocked, m.outside, m.offered = now.Add(req.Lease), req.Node, "", 0, offered
	return backend.Claimed{Row: b.row(st), Lease: bg.Lease, Body: body, Begun: clone(bg), NoLimits: len(m.limits)+len(m.reserved) == 0}, true, nil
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
	if v := row.fleetVersion(now); v != 0 && v != row.current {
		row.current = v
		row.rev++
		row.log = appendLog(row.log, backend.VersionChange{At: now, By: "fleet", Current: v})
	}
}

// fleetVersion is the highest version every live node serves: one it has
// a body of, or a body that upgrades from it (4.9 point 7). Zero when the
// live nodes share none.
func (row *flowRow) fleetVersion(now time.Time) int {
	best := 0
	for _, n := range row.nodes {
		if !row.live(n, now) {
			continue
		}
		for _, v := range n.flow.Versions {
			if v.Version > best && row.everyLiveRuns(v.Version, now) {
				best = v.Version
			}
		}
	}
	return best
}

// everyLiveRuns reports whether every live node has a body for version v.
func (row *flowRow) everyLiveRuns(v int, now time.Time) bool {
	for _, n := range row.nodes {
		if !row.live(n, now) {
			continue
		}
		if _, ok := n.flow.Body(v); !ok {
			return false
		}
	}
	return true
}

func (row *flowRow) live(n *nodeRow, now time.Time) bool {
	return row.liveWithin <= 0 || now.Sub(n.seen) <= row.liveWithin
}

func appendLog(log []backend.VersionChange, c backend.VersionChange) []backend.VersionChange {
	log = append(log, c)
	if len(log) > maxLog {
		log = log[len(log)-maxLog:]
	}
	return log
}

// seen refreshes a node's time on a flow's row (a renewal).
func (b *Backend) seen(flow, node string) {
	if row := b.flows[flow]; row != nil {
		if n := row.nodes[node]; n != nil {
			n.seen = b.clock.Now()
		}
	}
}

// Versions implements backend.Backend.
func (b *Backend) Versions(context.Context) ([]backend.VersionCount, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	counts := map[[2]any]*backend.VersionCount{}
	for _, st := range b.runs {
		if st.Status.Ended() {
			continue
		}
		k := [2]any{st.Flow, st.Pin}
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
	sort.Slice(out, func(i, j int) bool {
		if out[i].Flow != out[j].Flow {
			return out[i].Flow < out[j].Flow
		}
		return out[i].Pin < out[j].Pin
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
