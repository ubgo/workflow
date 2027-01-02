package backendtest_test

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// all reads a count below 0 as no bound, as a loop does that stops at n things
// exactly.
func all(n int) int {
	if n < 0 {
		return 1000
	}
	return n
}

// allOf is a fault that gives one method its count through all.
func allOf(method string) func(*memory.Backend) on {
	return always(on{upTo: func(m string, n int) int {
		if m == method {
			return all(n)
		}
		return n
	}})
}

var countFaults = []fault{
	{"a claim of a count below 0 has no bound", []string{"count/a-claim-of-none-takes-none"}, func(b *memory.Backend) on {
		return on{claim: func(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
			r.Max = all(r.Max)
			return b.Claim(ctx, r)
		}}
	}},
	{"Live of a count below 0 has no bound", []string{"count/live-and-done-list-none"}, func(b *memory.Backend) on {
		return on{live: func(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error) {
			return b.Live(ctx, flow, pin, all(n))
		}}
	}},
	{"MoveMatching of a count below 0 has no bound", []string{"count/movematching-moves-none"}, func(b *memory.Backend) on {
		return on{moveAll: func(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
			return b.MoveMatching(ctx, f, version, all(n))
		}}
	}},
	{"Prune of a count below 0 has no bound", []string{"count/prune-deletes-none"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, r backend.PruneRequest) (int, error) {
			r.N = all(r.N)
			return b.Prune(ctx, r)
		}}
	}},
	{"a Prune of no runs forgets the kept keys", []string{"count/prune-deletes-none"}, func(b *memory.Backend) on {
		return on{prune: func(ctx context.Context, r backend.PruneRequest) (int, error) {
			if r.N <= 0 { // the runs that ended by then are none, and the keys are all of them
				r.Before, r.N = r.Before.AddDate(-1, 0, 0), 1000
			}
			return b.Prune(ctx, r)
		}}
	}},
	{"FireDue of a count below 0 has no bound", []string{"count/firedue-returns-none"}, func(b *memory.Backend) on {
		return on{fire: func(ctx context.Context, n int) ([]backend.ScheduleRow, error) { return b.FireDue(ctx, all(n)) }}
	}},
	{"a Query with a Limit below 0 lists all", []string{"count/a-query-below-0-has-none"}, always(on{query: func(q *backend.RunQuery) { q.Limit = max(q.Limit, 0) }})},
	{"CancelMatching with a Limit below 0 cancels all", []string{"count/a-query-below-0-has-none"}, func(b *memory.Backend) on {
		return on{cancels: func(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
			q.Limit = max(q.Limit, 0)
			return b.CancelMatching(ctx, q)
		}}
	}},
	{"Done of a count below 0 has no bound", []string{"count/live-and-done-list-none"}, allOf("Done")},
	{"Holders of a count below 0 has no bound", []string{"count/holders-and-waiters-list-none"}, allOf("Holders")},
	{"Waiters of a count below 0 has no bound", []string{"count/holders-and-waiters-list-none"}, allOf("Waiters")},
}
