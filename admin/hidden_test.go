package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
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

// A parent stopped as changed by its child names the child in its own
// error: that is the parent's history and is shown to whoever may see the
// parent. The links to the child follow the child: ChangedBy, Children and
// the child's own list row are left out for a caller who may not see it.
func TestChangedChildLinksHidden(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(parent, orderV1)
	h, err := parent.Start(wd.ctx, eng, order{ID: "p-1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	id := h.Ref().ID
	kids, err := eng.Query(wd.ctx, backend.RunQuery{Flow: "order"})
	if err != nil || len(kids.Runs) != 1 {
		t.Fatalf("children %+v %v", kids, err)
	}
	child := kids.Runs[0].ID
	wd.serve(parent, orderEdited)
	a := admin.New(wd.eng)
	if err := a.Send(wd.ctx, child, approve.Name(), []byte("true"), ""); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	handler := func(all bool) http.Handler {
		return newHandler(t, a, admin.Auth[user]{
			Identify: func(*http.Request) (user, error) { return user{}, nil },
			Authorize: func(_ context.Context, req admin.Request[user]) error {
				if req.Resource.Run == child && !all {
					return errors.New("not yours")
				}
				return nil
			},
		})
	}
	detail := "/runs/" + url.PathEscape(string(id))
	all := do(t, handler(true), "GET", detail, "").Body.String()
	if !strings.Contains(all, "no longer matches") || !strings.Contains(all, `"changedBy":"`+string(child)) {
		t.Fatalf("allowed: the parent does not link its child: %s", all)
	}
	var d admin.RunDetail
	rec := do(t, handler(false), "GET", detail, "")
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &d) != nil {
		t.Fatalf("detail: %d %s", rec.Code, rec.Body)
	}
	if d.Error == nil || !strings.Contains(d.Error.Message, string(child)) || !strings.Contains(d.Error.Message, "no longer matches") {
		t.Errorf("the parent's own error is not shown as recorded: %+v", d.Error)
	}
	if d.ChangedBy != "" || len(d.Children) != 0 {
		t.Errorf("links to the hidden child: changedBy %q children %+v", d.ChangedBy, d.Children)
	}
	if d.Advice != nil {
		for _, s := range d.Advice.Steps {
			if s.Run != "" {
				t.Errorf("advice links run %s", s.Run)
			}
		}
	}
	for _, p := range []string{"/changed?flow=parent", "/runs?flow=parent", "/changed", "/runs?flow=order"} {
		var pg admin.Page
		rec := do(t, handler(false), "GET", p, "")
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &pg) != nil {
			t.Fatalf("%s: %d %s", p, rec.Code, rec.Body)
		}
		for _, r := range pg.Runs {
			if r.ID == child || r.ChangedBy != "" || pg.Next == child {
				t.Errorf("%s links the hidden child: %+v next %q", p, r, pg.Next)
			}
		}
	}
	for _, path := range []string{"/runs/" + url.PathEscape(string(child)), "/runs/" + url.PathEscape(string(child)) + "/reset-plan?from=~start"} {
		hidden := do(t, handler(false), "GET", path, "")
		missing := do(t, handler(false), "GET", "/runs/r_00000000000000000000000000000000", "")
		if hidden.Code != http.StatusNotFound || hidden.Body.String() != missing.Body.String() {
			t.Errorf("%s: %d %s, a missing run %s", path, hidden.Code, hidden.Body, missing.Body)
		}
	}
}

// flaky is a memory backend whose Get fails while down is set.
type flaky struct {
	*memory.Backend
	mu   sync.Mutex
	down bool
}

func (f *flaky) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	f.mu.Lock()
	down := f.down
	f.mu.Unlock()
	if down {
		return backend.RunRow{}, errors.New("connection refused")
	}
	return f.Backend.Get(ctx, ref)
}

// A run whose lookup fails for another reason than not found is refused
// before Authorize: a bare resource could pass a rule that refuses by flow.
func TestRunLookupFailsSafe(t *testing.T) {
	wd := newWorld(t)
	fb := &flaky{Backend: wd.be}
	eng := engine.New(fb, engine.Clock(wd.clock))
	if _, err := orderV1.Start(wd.ctx, eng, order{ID: "o-9"}); err != nil {
		t.Fatal(err)
	}
	page, err := eng.Query(wd.ctx, backend.RunQuery{Flow: "order"})
	if err != nil || len(page.Runs) != 1 {
		t.Fatalf("%+v %v", page, err)
	}
	run := page.Runs[0].ID
	var mu sync.Mutex
	var bare int
	hd := newHandler(t, admin.New(eng), admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			if req.Resource.Flow == "order" {
				return errors.New("no order runs")
			}
			if req.Resource.Run != "" {
				mu.Lock()
				bare++
				mu.Unlock()
			}
			return nil
		},
	})
	fb.mu.Lock()
	fb.down = true
	fb.mu.Unlock()
	for _, c := range []struct{ method, path, body string }{
		{"GET", "/runs/" + url.PathEscape(string(run)), ""},
		{"POST", "/runs/" + url.PathEscape(string(run)) + "/cancel", "{}"},
		{"GET", "/runs/" + url.PathEscape(string(run)) + "/reset-plan?from=~start", ""},
	} {
		if rec := do(t, hd, c.method, c.path, c.body); rec.Code != http.StatusInternalServerError {
			t.Errorf("%s %s: %d %s", c.method, c.path, rec.Code, rec.Body)
		}
	}
	if bare != 0 {
		t.Fatalf("Authorize saw a bare resource %d times", bare)
	}
}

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
