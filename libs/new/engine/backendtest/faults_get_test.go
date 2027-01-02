package backendtest_test

import (
	"context"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// cancelsNo is a fault of CancelMatching: it passes over the live runs with the
// status.
func cancelsNo(s workflow.RunStatus) func(*memory.Backend) on {
	return func(b *memory.Backend) on {
		return on{cancels: func(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
			if len(q.Statuses) == 0 {
				q.Statuses = []workflow.RunStatus{journal.RunQueued, journal.RunRunning, journal.RunWaiting, journal.RunFailed, journal.RunChanged}
			}
			q.Statuses = slices.DeleteFunc(slices.Clone(q.Statuses), func(x workflow.RunStatus) bool { return x == s })
			if len(q.Statuses) == 0 { // it would ask for every status
				return 0, nil, nil
			}
			return b.CancelMatching(ctx, q)
		}}
	}
}

var getFaults = []fault{
	{"a row does not say its key", []string{"get/by-flow-and-key"}, row(func(r *backend.RunRow) { r.Key = "" })},
	{"a query ignores its labels", []string{"query/filters"}, query(func(q *backend.RunQuery) { q.Labels = nil })},
	{"a query for a label without a value finds every run", []string{"query/an-empty-label-is-a-label"}, query(func(q *backend.RunQuery) {
		q.Labels = maps.Clone(q.Labels)
		maps.DeleteFunc(q.Labels, func(_, v string) bool { return v == "" })
	})},
	{"a query ignores its statuses", []string{"query/filters"}, query(func(q *backend.RunQuery) { q.Statuses = nil })},
	{"a query ignores its limit", []string{"query/pages"}, query(func(q *backend.RunQuery) { q.Limit = 0 })},
	{"a page says it is the last", []string{"query/pages"}, always(on{page: func(p *backend.RunPage) { p.Next = "" }})},
	{"a page lists its runs from the last to the first", []string{"query/pages"}, always(on{page: func(p *backend.RunPage) { slices.Reverse(p.Runs) }})},
	{"CancelMatching passes over failed runs", []string{"query/cancel-matching-counts-what-it-cancels"}, cancelsNo(journal.RunFailed)},
	{"CancelMatching passes over changed runs", []string{"query/cancel-matching-counts-what-it-cancels"}, cancelsNo(journal.RunChanged)},
	{"CancelMatching passes over waiting runs", []string{"query/cancel-matching-counts-what-it-cancels"}, cancelsNo(journal.RunWaiting)},
	{"CancelMatching writes nothing", []string{"query/cancel-matching-counts-what-it-cancels"}, always(on{
		cancels: func(context.Context, backend.RunQuery) (int, []journal.Change, error) { return 0, nil, nil }})},
	{"CancelMatching looks at one page of any runs", []string{"query/cancel-matching-counts-what-it-cancels"}, func(b *memory.Backend) on {
		return on{cancels: func(ctx context.Context, q backend.RunQuery) (n int, cs []journal.Change, err error) {
			p, err := b.Query(ctx, q)
			for _, r := range p.Runs {
				if _, e := b.Cancel(ctx, r.ID); e == nil && !r.CancelAsked {
					n++
				}
			}
			return n, nil, err
		}}
	}},
	{"CancelMatching does not judge a run again", []string{"query/cancel-matching-leaves-what-was-resumed"}, func(b *memory.Backend) on {
		var found, resumed meet
		var resumes atomic.Int32
		return on{
			cancels: func(ctx context.Context, q backend.RunQuery) (n int, cs []journal.Change, err error) {
				p, err := b.Query(ctx, q)
				found.wait()
				resumed.wait()
				for _, r := range p.Runs {
					if _, e := b.Cancel(ctx, r.ID); e == nil {
						n++
					}
				}
				return n, nil, err
			},
			resume: func(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
				if resumes.Add(1) <= 10 { // the case begins the cancel after these
					return b.Resume(ctx, id)
				}
				found.wait()
				defer resumed.wait() // the first one is done before the first cancel
				return b.Resume(ctx, id)
			},
		}
	}},
	{"a query ignores EndedBefore", []string{"query/ended-before"}, query(func(q *backend.RunQuery) { q.EndedBefore = time.Time{} })},
}
