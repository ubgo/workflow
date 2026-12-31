package memory

import (
	"cmp"
	"context"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Query implements backend.Querier: the matching runs by run id, one page of
// Limit runs at a time, or all of them when Limit is 0. RunPage.Next is the
// After of the next page.
func (b *Backend) Query(_ context.Context, q backend.RunQuery) (backend.RunPage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.query(q), nil
}

// query is Query, for a caller that holds the lock.
func (b *Backend) query(q backend.RunQuery) backend.RunPage {
	var page backend.RunPage
	if q.Limit < 0 {
		return page
	}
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

// matches reports whether a run fits the query, but for its place among the
// pages.
func matches(st *journal.RunState, q backend.RunQuery) bool {
	if q.Flow != "" && st.Flow != q.Flow || len(q.Statuses) > 0 && !slices.Contains(q.Statuses, st.Status) {
		return false
	}
	if !q.EndedBefore.IsZero() && (st.Ended.IsZero() || !st.Ended.Before(q.EndedBefore)) {
		return false
	}
	for k, v := range q.Labels {
		if got, ok := st.Labels[k]; !ok || got != v {
			return false
		}
	}
	return true
}

// sortedIDs are the ids of all runs, in order.
func (b *Backend) sortedIDs() []workflow.RunID {
	ids := make([]workflow.RunID, 0, len(b.runs))
	for id := range b.runs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// CancelMatching implements backend.Querier: it cancels up to Limit matching
// runs, all when Limit is 0 and none below 0, each as Cancel does. Only a run it cancels counts
// toward the limit, so an answer of 0 means that nothing is left to cancel.
// Each run is judged as it is when its turn comes: a cancel before it may have
// ended it.
func (b *Backend) CancelMatching(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	var changes []journal.Change
	if q.Limit < 0 {
		return 0, nil, nil
	}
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
		n++
		changes = append(changes, cs...)
	}
	return n, clone(changes), nil
}

// SetPaused implements backend.Pauser: claims pass over the runs of a paused
// flow or queue until it is let go on. A run that a worker has goes on, and a
// new one can be started and waits. A target names a flow or a queue: one with
// both pauses neither, and the zero target is the queue of the runs that name
// none.
func (b *Backend) SetPaused(_ context.Context, t backend.PauseTarget, paused bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if paused {
		b.paused[t] = true
	} else {
		delete(b.paused, t)
	}
	return nil
}

// Paused implements backend.Pauser: what is paused now, by flow, then by
// queue.
func (b *Backend) Paused(context.Context) ([]backend.PauseTarget, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []backend.PauseTarget
	for t := range b.paused {
		out = append(out, t)
	}
	slices.SortFunc(out, func(x, y backend.PauseTarget) int {
		return cmp.Or(cmp.Compare(x.Flow, y.Flow), cmp.Compare(x.Queue, y.Queue))
	})
	return out, nil
}
