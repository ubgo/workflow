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

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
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

// A write refused at the gate (the API closed, no identity) is audited,
// with no principal.
func TestAuditGateRefusals(t *testing.T) {
	_, a, _ := changedRun(t)
	var got []admin.AuditEntry
	sink := func(_ context.Context, e admin.AuditEntry) { got = append(got, e) }
	closed := newHandler(t, a, admin.Auth[user]{}, admin.WithAudit(sink))
	noID := newHandler(t, a, admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{}, errors.New("no cookie") },
		Authorize: func(context.Context, admin.Request[user]) error { return nil },
	}, admin.WithAudit(sink))
	do(t, closed, "POST", "/pause", `{"queue":"q"}`)
	do(t, noID, "POST", "/pause", `{"queue":"q"}`)
	do(t, noID, "GET", "/runs", "")
	if len(got) != 2 {
		t.Fatalf("audit %+v", got)
	}
	if got[0].Status != http.StatusForbidden || got[0].Who != nil || got[0].Path != "/pause" || got[0].Allowed {
		t.Errorf("closed entry %+v", got[0])
	}
	if got[1].Status != http.StatusUnauthorized || got[1].Who != nil || !strings.Contains(got[1].Err, "no cookie") {
		t.Errorf("no identity entry %+v", got[1])
	}
}
