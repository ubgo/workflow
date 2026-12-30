package backendtest

import (
	"slices"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

func init() {
	register("query/filters", queryFilters)
	register("query/pages", queryPages)
	register("query/cancel-matching-counts-what-it-cancels", queryCancel)
}

// querier is the backend's Querier, or the case is skipped.
func (f *fixture) querier() backend.Querier {
	f.t.Helper()
	f.need(backend.CapQuery)
	return f.be.(backend.Querier)
}

// query returns the ids of a page's runs and where the next one starts.
func (f *fixture) query(q backend.RunQuery) ([]workflow.RunID, workflow.RunID) {
	f.t.Helper()
	p, err := f.querier().Query(f.ctx, q)
	f.no("query", err)
	out := make([]workflow.RunID, len(p.Runs))
	for i, r := range p.Runs {
		out[i] = r.ID
	}
	return out, p.Next
}

// queryFilters: a query returns the runs that match every filter it sets, a
// run only when it has every label asked for.
func queryFilters(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.querier()
	labels := backend.Has(f.be, backend.CapLabels)
	mk := func(flow string, l map[string]string) workflow.RunID {
		nr := newRun(flow, "")
		if labels {
			nr.Labels = l
		}
		return f.create(nr)[0]
	}
	acme, gold := mk("qa", map[string]string{"tenant": "acme"}), mk("qa", map[string]string{"tenant": "acme", "tier": "gold"})
	widgets, other := mk("qa", map[string]string{"tenant": "widgets", "tier": "gold"}), mk("qb", map[string]string{"tenant": "acme"})
	f.cancel("a queued run", widgets, true, nil)
	same := func(what string, q backend.RunQuery, want ...workflow.RunID) {
		t.Helper()
		got, next := f.query(q)
		slices.Sort(want)
		slices.Sort(got)
		if !slices.Equal(got, want) || next != "" {
			t.Fatalf("query by %s: %v, next %q; want %v and no next page", what, got, next, want)
		}
	}
	same("nothing", backend.RunQuery{}, acme, gold, widgets, other)
	same("flow", backend.RunQuery{Flow: "qa"}, acme, gold, widgets)
	same("status", backend.RunQuery{Statuses: []workflow.RunStatus{journal.RunCancelled, journal.RunDone}}, widgets)
	same("two statuses", backend.RunQuery{Flow: "qa", Statuses: []workflow.RunStatus{journal.RunCancelled, journal.RunQueued}}, acme, gold, widgets)
	if !labels {
		return
	}
	same("label", backend.RunQuery{Labels: map[string]string{"tenant": "acme"}}, acme, gold, other)
	same("two labels", backend.RunQuery{Labels: map[string]string{"tenant": "acme", "tier": "gold"}}, gold)
	same("flow and label", backend.RunQuery{Flow: "qb", Labels: map[string]string{"tenant": "acme"}}, other)
}

// queryPages: pages of Limit runs, each started after the last one's Next,
// give every run once; the last page has no Next.
func queryPages(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.querier()
	var want, got []workflow.RunID
	for range 5 {
		want = append(want, f.one("qp"))
	}
	q := backend.RunQuery{Flow: "qp", Limit: 2}
	for page := 1; ; page++ {
		ids, next := f.query(q)
		got = append(got, ids...)
		if len(ids) > 2 || page > 3 {
			t.Fatalf("page %d has %d runs, want pages of 2, 2 and 1", page, len(ids))
		}
		if next == "" {
			break
		}
		q.After = next
	}
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("the pages give %v, want each of %v once", got, want)
	}
}

// queryCancel: CancelMatching cancels up to Limit matching runs as Cancel
// does, and counts only those: a run that ended, or that has the request
// already, takes no place, so a loop over it stops when nothing is left.
func queryCancel(t *testing.T, h Harness) {
	f := newFixture(t, h)
	qr := f.querier()
	for range 5 {
		f.done(f.claimOne("qc", f.one("qc")))
	}
	running := f.one("qc")
	f.claimOne("qc", running)
	var queued []workflow.RunID
	for range 3 {
		queued = append(queued, f.one("qc"))
	}
	other := f.one("qd")
	q := backend.RunQuery{Flow: "qc", Limit: 3}
	for _, want := range []int{3, 1, 0} {
		if n, _, err := qr.CancelMatching(f.ctx, q); err != nil || n != want {
			t.Fatalf("CancelMatching of 4 live runs in chunks of 3: %d, %v; want %d", n, err, want)
		}
	}
	for _, id := range queued {
		f.status(id, journal.RunCancelled)
	}
	if r := f.get(running); r.Status != journal.RunRunning || !r.CancelAsked {
		t.Fatalf("the running run is %s, asked %v; want running, asked", r.Status, r.CancelAsked)
	}
	f.status(other, journal.RunQueued)
}
