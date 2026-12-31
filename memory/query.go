package memory

import (
	"cmp"
	"context"
	"slices"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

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

func (b *Backend) sortedIDs() []workflow.RunID {
	ids := make([]workflow.RunID, 0, len(b.runs))
	for id := range b.runs {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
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
	b.mu.Lock()
	defer b.mu.Unlock()
	if paused {
		b.paused[t] = true
	} else {
		delete(b.paused, t)
	}
	return nil
}

// Paused implements backend.Pauser.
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
