package backendtest_test

import (
	"context"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// lackedCase is the case of NeedLister.
const lackedCase = "keys/runs-nobody-opens-are-listed"

var keyFaults = []fault{
	{"a retired key is not asked for", []string{"keys/a-new-hash-key-keeps-every-run"}, always(on{request: func(r *backend.ClaimRequest) {
		has := r.Holds
		r.Holds = func(need string) bool { return need != "hash:h1" && has(need) }
	}})},
	{"a run that goes on forgets the input it was started with", []string{"keys/a-run-that-goes-on-moves-to-the-new-key"}, always(on{view: func(v *journal.View) { v.StartInput = v.Input }})},
	{"runs nobody opens are not listed", []string{lackedCase}, always(on{lacked: func(p *backend.LackedPage) { p.Runs = nil }})},
	{"a run an operator holds is listed as nobody's", []string{lackedCase}, func(b *memory.Backend) on {
		var held workflow.RunID
		return on{
			acquire: func(ctx context.Context, id workflow.RunID) (journal.Lease, error) {
				held = id
				return b.AcquireForOperator(ctx, id)
			},
			lacked: func(p *backend.LackedPage) {
				if r, err := b.Get(context.Background(), workflow.RunRef{ID: held}); err == nil {
					at := slices.IndexFunc(p.Runs, func(x backend.LackedRuns) bool { return x.Need > "hash:held" })
					p.Runs = slices.Insert(p.Runs, max(at, 0), backend.LackedRuns{Flow: r.Flow, Need: "hash:held", Run: r.ID, OldestDue: r.DueAt})
				}
			},
		}
	}},
	{"a list of runs nobody opens says it is partial", []string{lackedCase}, always(on{lacked: func(p *backend.LackedPage) { p.Partial = true }})},
	{"a run is listed as nobody's before its time", []string{lackedCase}, always(on{lacks: func(q *backend.LackedQuery) { q.Before = q.Before.Add(time.Hour) }})},
	{"runs of every flow are listed as nobody's", []string{lackedCase}, always(on{lacks: func(q *backend.LackedQuery) { q.Flows = nil }})},
	{"a run is listed though the caller has its key", []string{lackedCase}, always(on{lacks: func(q *backend.LackedQuery) { q.Holds = nil }})},
	{"a list of runs nobody opens says no time", []string{lackedCase}, always(on{lacked: func(p *backend.LackedPage) {
		for i := range p.Runs {
			p.Runs[i].OldestDue = time.Time{}
		}
	}})},
}
