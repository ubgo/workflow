package backendtest_test

import (
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

// lackedCase is the case of NeedLister.
const lackedCase = "keys/runs-nobody-opens-are-listed"

var keyFaults = []fault{
	{"a retired key is not asked for", []string{"keys/a-new-hash-key-keeps-every-run"}, always(on{request: func(r *backend.ClaimRequest) {
		has := r.Holds
		r.Holds = func(need string) bool { return need != "hash:h1" && has(need) }
	}})},
	{"runs nobody opens are not listed", []string{lackedCase}, always(on{lacked: func(p *backend.LackedPage) { p.Runs = nil }})},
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
