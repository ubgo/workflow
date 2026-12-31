package backendtest_test

import (
	"context"
	"time"

	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

var getFaults = []fault{
	{"a row does not say its key", []string{"get/by-flow-and-key"}, row(func(r *backend.RunRow) { r.Key = "" })},
	{"a query ignores its labels", []string{"query/filters"}, query(func(q *backend.RunQuery) { q.Labels = nil })},
	{"a query ignores its statuses", []string{"query/filters"}, query(func(q *backend.RunQuery) { q.Statuses = nil })},
	{"a query ignores its limit", []string{"query/pages"}, query(func(q *backend.RunQuery) { q.Limit = 0 })},
	{"a page says it is the last", []string{"query/pages"}, always(on{page: func(p *backend.RunPage) { p.Next = "" }})},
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
	{"a query ignores EndedBefore", []string{"query/ended-before"}, query(func(q *backend.RunQuery) { q.EndedBefore = time.Time{} })},
}
