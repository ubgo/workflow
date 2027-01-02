package backendtest

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

var getCases = []testCase{
	{"get/by-flow-and-key", getByKey},
	{"query/filters", queryFilters},
	{"query/an-empty-label-is-a-label", queryEmptyLabel},
	{"query/pages", queryPages},
	{"query/cancel-matching-counts-what-it-cancels", queryCancel},
	{"query/cancel-matching-leaves-what-was-resumed", queryCancelResumed},
	{"query/ended-before", queryEndedBefore},
}

// queryEmptyLabel: a query for a label with the value "" finds the runs that have it
// so, and not those without the label. A cancel by that query cancels no other.
func queryEmptyLabel(t *testing.T, h Harness) {
	f := newFixture(t, h)
	qr := f.querier()
	f.need(backend.CapLabels)
	with := newRun("el", "")
	with.Labels = map[string]string{"tenant": ""}
	has, plain := f.create(with)[0], f.createRun("el")
	q := backend.RunQuery{Flow: "el", Labels: map[string]string{"tenant": ""}}
	if got, _ := f.query(q); len(got) != 1 || got[0] != has {
		t.Errorf("a query for the label tenant with no value: %v, want run %s alone", got, has)
	}
	n, _, err := qr.CancelMatching(f.ctx, q)
	f.noErr("cancel matching", err)
	if n != 1 {
		t.Errorf("it cancelled %d runs, want 1", n)
	}
	f.wantStatus(plain, journal.RunQueued)
}

// getByKey: Get finds a keyed run by its flow and key, and the same key on
// another flow names nothing.
func getByKey(t *testing.T, h Harness) {
	f := newFixture(t, h)
	id := f.create(newRun("gk", "order-7"))[0]
	r, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "gk", Key: "order-7"})
	if err != nil || r.ID != id || r.Key != "order-7" || r.Flow != "gk" {
		t.Fatalf("get by flow and key: %+v, %v; want run %s", r, err, id)
	}
	if _, err := f.be.Get(f.ctx, workflow.RunRef{Flow: "other", Key: "order-7"}); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("get of the key on another flow: %v, want ErrNotFound", err)
	}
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
// give every run once, by run id, the lowest first; the last page has no Next.
func queryPages(t *testing.T, h Harness) {
	f := newFixture(t, h)
	f.querier()
	var want, got []workflow.RunID
	for range 5 {
		want = append(want, f.createRun("qp"))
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
	if !slices.Equal(got, want) {
		t.Fatalf("the pages give %v, want each of %v once, in this order", got, want)
	}
}

// queryCancel: CancelMatching cancels up to Limit matching runs as Cancel
// does, and counts only those: a run that ended, or that has the request
// already, takes no place, so a loop over it stops when nothing is left. A
// failed, a changed and a waiting run have not ended, so they are cancelled too.
func queryCancel(t *testing.T, h Harness) {
	f := newFixture(t, h)
	qr := f.querier()
	for range 5 {
		f.done(f.claimOne("qc", f.createRun("qc")))
	}
	cancels := func(q backend.RunQuery, want int) {
		t.Helper()
		if n, _, err := qr.CancelMatching(f.ctx, q); err != nil || n != want {
			t.Fatalf("CancelMatching of %+v: %d, %v; want %d", q, n, err, want)
		}
	}
	left := func(s workflow.RunStatus) workflow.RunID {
		t.Helper()
		id := f.createRun("qc")
		f.settle(f.claimOne("qc", id), journal.Settlement{Status: s})
		return id
	}
	for _, s := range []workflow.RunStatus{journal.RunFailed, journal.RunChanged} {
		id, q := left(s), backend.RunQuery{Flow: "qc", Statuses: []workflow.RunStatus{s}}
		cancels(q, 1)
		f.wantStatus(id, journal.RunCancelled)
		cancels(q, 0)
	}
	idle := []workflow.RunID{left(journal.RunWaiting)}
	running := f.createRun("qc")
	f.claimOne("qc", running)
	for range 3 {
		idle = append(idle, f.createRun("qc"))
	}
	other := f.createRun("qd")
	for _, want := range []int{3, 2, 0} { // 5 live runs in chunks of 3
		cancels(backend.RunQuery{Flow: "qc", Limit: 3}, want)
	}
	for _, id := range idle {
		f.wantStatus(id, journal.RunCancelled)
	}
	if r := f.get(running); r.Status != journal.RunRunning || !r.CancelAsked {
		t.Fatalf("the running run is %s, asked %v; want running, asked", r.Status, r.CancelAsked)
	}
	f.wantStatus(other, journal.RunQueued)
}

// queryCancelResumed: a run is judged by the whole query at the moment of its cancel.
// Somebody resumes failed runs while another cancels the failed ones: a run whose
// Resume went through is queued, and no such cancel ends it any more. Some are resumed
// before the cancel, some beside it, and some are not.
func queryCancelResumed(t *testing.T, h Harness) {
	f := newFixture(t, h)
	qr := f.querier()
	var ids []workflow.RunID
	for range 40 {
		id := f.createRun("qr")
		c := f.claimOne("qr", id)
		f.noErr("put", f.be.Put(f.ctx, id, c.Lease, rec("step#0", journal.StatusDone))) // a plain job is not resumed
		f.settle(c, journal.Settlement{Status: journal.RunFailed})
		ids = append(ids, id)
	}
	const left, before = 10, 10 // the first ones stay failed; the last ones are resumed before the cancel
	var wg sync.WaitGroup
	var resumed []workflow.RunID
	for i, id := range slices.Backward(ids) { // the cancel comes to the last one last
		if i == len(ids)-1-before {
			wg.Add(1)
			go func() {
				defer wg.Done()
				q := backend.RunQuery{Flow: "qr", Statuses: []workflow.RunStatus{journal.RunFailed}}
				if _, _, err := qr.CancelMatching(f.ctx, q); err != nil {
					t.Errorf("cancel matching: %v", err)
				}
			}()
		}
		if i < left {
			break
		}
		switch _, err := f.be.Resume(f.ctx, id); {
		case err == nil:
			resumed = append(resumed, id)
		case !errors.Is(err, journal.ErrRunEnded):
			t.Errorf("resume of a run that failed, or was cancelled: %v", err)
		}
	}
	wg.Wait()
	if len(resumed) < before {
		t.Errorf("%d runs were resumed, want the %d before the cancel at least", len(resumed), before)
	}
	for _, id := range ids[:left] {
		f.wantStatus(id, journal.RunCancelled)
	}
	for _, id := range resumed {
		if r := f.get(id); r.Status != journal.RunQueued {
			t.Errorf("run %s is %s: its resume went through, and then a cancel of the failed runs ended it", id, r.Status)
		}
	}
}

// queryEndedBefore: EndedBefore keeps only runs whose end time is set and
// before it; a live run never matches.
func queryEndedBefore(t *testing.T, h Harness) {
	f := newFixture(t, h)
	qr := f.querier()
	done := func() workflow.RunID {
		id := f.createRun("eb")
		f.done(f.claimOne("eb", id))
		return id
	}
	early := done()
	f.wait(time.Second)
	cut := f.now()
	f.wait(time.Second)
	done()
	f.createRun("eb")
	p, err := qr.Query(f.ctx, backend.RunQuery{Flow: "eb", EndedBefore: cut})
	if err != nil || len(p.Runs) != 1 || p.Runs[0].ID != early {
		t.Fatalf("EndedBefore matched %d runs (%v), want %s alone", len(p.Runs), err, early)
	}
}
