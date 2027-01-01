package memory

import (
	"cmp"
	"context"
	"maps"
	"slices"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Lacked implements backend.NeedLister: the due runs that need something the
// caller does not have, by flow and need. It walks every run, as a claim does,
// so its answer is never partial.
func (b *Backend) Lacked(_ context.Context, q backend.LackedQuery) (backend.LackedPage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.clock.Now()
	waits := b.waiters(b.offersAt(now), now)
	type flowNeed struct{ flow, need string }
	oldest := map[flowNeed]backend.LackedRuns{}
	for id, st := range b.runs {
		if !b.claimable(st, now) || len(q.Flows) > 0 && !slices.Contains(q.Flows, st.Flow) {
			continue
		}
		if st.Status == journal.RunRunning && st.CancelAsked { // a claim ends it, and hands it to nobody
			continue
		}
		lacks := slices.DeleteFunc(needsOf(st), func(n string) bool { return backend.Opens(q.Holds, []string{n}) })
		if len(lacks) == 0 {
			continue
		}
		waiting, asks := waits(id)
		since := b.claimableSince(st, asks)
		if waiting || since.After(q.Before) {
			continue
		}
		for _, n := range lacks {
			r := backend.LackedRuns{Flow: st.Flow, Need: n, Run: id, OldestDue: since}
			if was, ok := oldest[flowNeed{st.Flow, n}]; !ok || cmp.Or(since.Compare(was.OldestDue), cmp.Compare(id, was.Run)) < 0 {
				oldest[flowNeed{st.Flow, n}] = r
			}
		}
	}
	return backend.LackedPage{Runs: slices.SortedFunc(maps.Values(oldest), func(x, y backend.LackedRuns) int {
		return cmp.Or(cmp.Compare(x.Flow, y.Flow), cmp.Compare(x.Need, y.Need))
	})}, nil
}
