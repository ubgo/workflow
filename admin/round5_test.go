package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// A schedule's last run is named only to a caller who may see it.
func TestScheduleLastRunHidden(t *testing.T) {
	wd := scheduledWorld(t)
	eng := wd.serve(orderV1)
	for range 3 {
		wd.clock.Advance(24 * time.Hour)
		wd.idle()
	}
	a := admin.New(eng)
	var all struct{ Schedules []admin.Schedule }
	if err := json.Unmarshal(do(t, newHandler(t, a, (&allowAll{}).auth()), "GET", "/schedules", "").Body.Bytes(), &all); err != nil ||
		len(all.Schedules) != 1 || all.Schedules[0].LastRun == "" {
		t.Fatalf("allowed: %+v %v", all, err)
	}
	last := all.Schedules[0].LastRun
	deny := newHandler(t, a, admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			if req.Resource.Run == last {
				return errors.New("not yours")
			}
			return nil
		},
	})
	for _, p := range []string{"/schedules", "/schedules/order/nightly"} {
		if body := do(t, deny, "GET", p, "").Body.String(); strings.Contains(body, string(last)) {
			t.Errorf("%s names the hidden last run: %s", p, body)
		}
	}
}

// failCancels is a memory backend whose Cancel fails after the first.
type failCancels struct {
	*flaky
	mu sync.Mutex
	n  int
}

func (f *failCancels) Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error) {
	f.mu.Lock()
	f.n++
	n := f.n
	f.mu.Unlock()
	if n > 1 {
		return nil, errors.New("connection refused")
	}
	return f.flaky.Backend.Cancel(ctx, id)
}

// A bulk action stopped by an outage answers the error with the counts of
// the runs it changed before it.
func TestBulkPartialCounts(t *testing.T) {
	wd := newWorld(t)
	fb := &failCancels{flaky: &flaky{Backend: wd.be}}
	eng := engine.New(fb, engine.Clock(wd.clock))
	for _, id := range []string{"b-1", "b-2", "b-3"} {
		if _, err := orderV1.Start(wd.ctx, eng, order{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	h := newHandler(t, admin.New(eng), (&allowAll{}).auth())
	rec := do(t, h, "POST", "/runs/cancel", `{"flow":"order"}`)
	var body struct {
		Error struct{ Code string }
		Bulk  *admin.Bulk
	}
	if rec.Code != http.StatusInternalServerError || json.Unmarshal(rec.Body.Bytes(), &body) != nil || body.Bulk == nil ||
		body.Bulk.Changed != 1 || body.Bulk.Failed != 0 || body.Bulk.Matched != 3 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

// A list's Authorize sees the limit the list applies, not the one asked.
func TestListAuthorizeSeesLimit(t *testing.T) {
	_, a, _ := changedRun(t)
	allow := &allowAll{}
	h := newHandler(t, a, allow.auth())
	for path, want := range map[string]int{"/runs?limit=100000": admin.MaxLimit, "/runs": admin.DefaultLimit, "/changed?limit=7": 7} {
		allow.seen = nil
		do(t, h, "GET", path, "")
		if q := allow.seen[0].Resource.Query; q == nil || q.Limit != want {
			t.Errorf("%s authorized %+v, want limit %d", path, q, want)
		}
	}
}

// getFails fails the lookup of one run for another reason than not found.
type getFails struct {
	*memory.Backend
	id workflow.RunID
}

func (g *getFails) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	if ref.ID == g.id {
		return backend.RunRow{}, errors.New("connection refused")
	}
	return g.Backend.Get(ctx, ref)
}

// A run whose lookup fails is treated as one the caller may not see: the
// parent's Children list leaves the child out while the child cannot be
// read, even when Authorize allows everything; the parent's own records
// (the call's outcome) are still shown.
func TestLookupFailureHides(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(pfail, failing)
	if _, err := pfail.Start(wd.ctx, eng, order{ID: "f-2"}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	p, c := onlyRun(t, eng, wd, "pfail"), onlyRun(t, eng, wd, "charge")
	down := engine.New(&getFails{Backend: wd.be, id: c}, engine.Clock(wd.clock))
	h := newHandler(t, admin.New(down, admin.WithPayloads(), admin.WithLabels()), admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(context.Context, admin.Request[user]) error { return nil },
	})
	up := newHandler(t, admin.New(eng, admin.WithPayloads(), admin.WithLabels()), admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(context.Context, admin.Request[user]) error { return nil },
	})
	run := "/runs/" + url.PathEscape(string(p))
	for name, hd := range map[string]http.Handler{"readable": up, "lookup fails": h} {
		var d admin.RunDetail
		rec := do(t, hd, "GET", run, "")
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &d) != nil {
			t.Fatalf("%s: detail %d %s", name, rec.Code, rec.Body)
		}
		if got, want := len(d.Children), map[string]int{"readable": 1, "lookup fails": 0}[name]; got != want {
			t.Errorf("%s: %d children, want %d: %+v", name, got, want, d.Children)
		}
		if !strings.Contains(rec.Body.String(), "card declined") {
			t.Errorf("%s: the call's outcome is not shown: %s", name, rec.Body)
		}
	}
}

// A list's cursor is the last row shown: a page that ends in hidden rows
// still leads to the rows after them, and never names a hidden run.
func TestListCursorSkipsHidden(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	for _, id := range []string{"k-1", "k-2", "k-3"} {
		if _, err := orderV1.Start(wd.ctx, eng, order{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	a := admin.New(eng)
	all, err := a.Runs(wd.ctx, backend.RunQuery{Flow: "order"})
	if err != nil || len(all.Runs) != 3 {
		t.Fatalf("%+v %v", all, err)
	}
	hidden := all.Runs[1].ID
	h := newHandler(t, a, admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			if req.Resource.Run == hidden {
				return errors.New("not yours")
			}
			return nil
		},
	})
	for _, limit := range []string{"1", "2"} { // 1: a page of hidden rows only; 2: a page that ends in one
		var got []workflow.RunID
		after := ""
		for range 5 {
			var pg admin.Page
			rec := do(t, h, "GET", "/runs?flow=order&limit="+limit+"&after="+after, "")
			if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &pg) != nil || pg.Next == hidden {
				t.Fatalf("limit %s: %d %s", limit, rec.Code, rec.Body)
			}
			for _, r := range pg.Runs {
				got = append(got, r.ID)
			}
			if pg.Next == "" {
				break
			}
			after = string(pg.Next)
		}
		if want := []workflow.RunID{all.Runs[0].ID, all.Runs[2].ID}; !slices.Equal(got, want) {
			t.Fatalf("limit %s: paged %v, want %v", limit, got, want)
		}
	}
}

// noFlow reads one run's row with no flow, as a pruned or foreign row
// could be.
type noFlow struct {
	*memory.Backend
	id workflow.RunID
}

func (n *noFlow) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	row, err := n.Backend.Get(ctx, ref)
	if ref.ID == n.id {
		row.Flow = ""
	}
	return row, err
}

func (n *noFlow) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	p, err := n.Backend.Query(ctx, q)
	for i := range p.Runs {
		if p.Runs[i].ID == n.id {
			p.Runs[i].Flow = ""
		}
	}
	return p, err
}

// A run whose row names no flow fails closed: a rule that refuses by flow
// cannot see it, so it is not found and not listed.
func TestNoFlowFailsClosed(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	if _, err := orderV1.Start(wd.ctx, eng, order{ID: "n-1"}); err != nil {
		t.Fatal(err)
	}
	id := onlyRun(t, eng, wd, "order")
	blank := engine.New(&noFlow{Backend: wd.be, id: id}, engine.Clock(wd.clock))
	h := newHandler(t, admin.New(blank), admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			if req.Resource.Flow == "order" {
				return errors.New("no order runs")
			}
			return nil
		},
	})
	for _, c := range []struct{ method, path, body string }{
		{"GET", "/runs/" + string(id), ""}, {"POST", "/runs/" + string(id) + "/cancel", "{}"},
	} {
		if rec := do(t, h, c.method, c.path, c.body); rec.Code != http.StatusNotFound {
			t.Errorf("%s %s: %d %s", c.method, c.path, rec.Code, rec.Body)
		}
	}
	if rec := do(t, h, "GET", "/runs", ""); rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), string(id)) {
		t.Errorf("list: %d %s", rec.Code, rec.Body)
	}
}
