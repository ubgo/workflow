package memory

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Claim implements backend.Backend: it notes what the node serves, ends the
// cancelled runs of dead workers, and leases up to Max due runs to the node,
// the highest priority first. Runs answered with an error were leased before
// it: the caller has them, to run or to give back.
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
	users := b.usersByKey()
	for _, st := range b.due(req, users, now) {
		if len(out) == req.Max {
			break
		}
		c, ok, err := b.take(ctx, st, req, users, now)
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

// maxDead is how many dead workers' cancelled runs one claim ends.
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
func (b *Backend) due(req backend.ClaimRequest, users keyUsers, now time.Time) []*journal.RunState {
	var out []*journal.RunState
	since := map[workflow.RunID]time.Time{}
	waits := b.waiters(users, now)
	for id, st := range b.runs {
		f, ok := req.Flows[st.Flow]
		if !ok || !b.claimable(st, now) || !backend.Opens(req.Holds, needsOf(st)) {
			continue
		}
		m := b.meta[id]
		if _, ok := f.Body(st.Pin); !ok {
			continue
		}
		if len(req.Queues) > 0 && !slices.Contains(req.Queues, m.queue) {
			continue
		}
		waiting, asks := waits(id)
		if waiting {
			continue
		}
		since[id] = b.claimableSince(st, asks)
		out = append(out, st)
	}
	slices.SortFunc(out, func(x, y *journal.RunState) int {
		mx, my := b.meta[x.Run], b.meta[y.Run]
		return cmp.Or(cmp.Compare(my.priority, mx.priority), since[x.Run].Compare(since[y.Run]), cmp.Compare(mx.seq, my.seq))
	})
	return out
}

// claimableSince is since when a claim may take a claimable run: when it became
// due, or, while its key is still full, since when it may ask again (waiters).
func (b *Backend) claimableSince(st *journal.RunState, asks time.Time) time.Time {
	if due := b.dueSince(st); due.After(asks) {
		return due
	}
	return asks // at its old place it would come before the others at every recheck
}

// dueSince is when a runnable run became due: its due time, or the end of its
// dead worker's lease.
func (b *Backend) dueSince(st *journal.RunState) time.Time {
	if st.Status == journal.RunRunning {
		return b.meta[st.Run].leaseEnd
	}
	return st.DueAt
}

// claimable reports whether a claim may take the run now: runnable, and neither
// its flow nor its queue is paused. Whether the worker that asks serves the run,
// and whether the run waits for a full limit, are questions of their own.
func (b *Backend) claimable(st *journal.RunState, now time.Time) bool {
	return b.runnable(st, now) &&
		!b.paused[backend.PauseTarget{Flow: st.Flow}] &&
		!b.paused[backend.PauseTarget{Queue: b.meta[st.Run].queue}]
}

// runnable reports whether the run has work that nobody does now: it is due and
// not held by an operator, whose lease leaves the due time as it was, or it is
// running under a lease that ended.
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

// needsOf is what a worker must hold to open the run.
func needsOf(st *journal.RunState) []string { return backend.Needs(st.KeyHash, st.NeedsKey) }

// take leases one run to the claiming worker.
func (b *Backend) take(ctx context.Context, st *journal.RunState, req backend.ClaimRequest, users keyUsers, now time.Time) (backend.Claimed, bool, error) {
	f := req.Flows[st.Flow]
	body, _ := f.Body(st.Pin)
	up := 0
	for _, v := range f.Versions {
		if v.Version == body {
			up = v.UpgradeFrom
		}
	}
	m := b.meta[st.Run]
	// What a dead worker's claim took is the next waiter's: a run that kills each
	// worker keeps no slot from the others.
	offered := ""
	if st.Status != journal.RunRunning && m.blocked != "" && b.offers(m.blocked, users()[m.blocked], now)[st.Run] {
		offered = m.blocked
	}
	bg, err := b.store.Begin(ctx, journal.BeginRequest{
		Run:         st.Run,
		Flow:        st.Flow,
		Version:     body,
		UpgradeFrom: up,
		Input:       st.StartInput,
		InputFP:     st.StartFP,
		Dry:         st.Dry,
		Now:         now,
	})
	if err != nil || bg.Lease == (journal.Lease{}) { // refused, or ended by the claim itself: its changes say so
		return backend.Claimed{Begun: bg}, false, err
	}
	m.leaseEnd = now.Add(req.Lease)
	m.node = req.Node
	m.blocked = ""
	m.outside = 0
	m.offered = offered
	return backend.Claimed{Row: b.row(st), Lease: bg.Lease, Body: body, Begun: clone(bg), NoLimits: len(m.limits)+len(m.reserved) == 0}, true, nil
}
