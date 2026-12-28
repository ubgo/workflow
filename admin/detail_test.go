package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
)

// parent calls orderV1 as a child and waits for it.
var parent = workflow.Define("parent", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Call(ctx, "sub", orderV1, in)
})

// A run's detail names only the children the caller may see.
func TestChildrenHidden(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(parent, orderV1)
	h, err := parent.Start(wd.ctx, eng, order{ID: "p-1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	id := h.Ref().ID
	a := admin.New(eng)
	only := func(allowChildren bool) admin.RunDetail {
		hd := admin.NewHandler(a, admin.Auth[user]{
			Identify: func(*http.Request) (user, error) { return user{}, nil },
			Authorize: func(_ context.Context, req admin.Request[user]) error {
				if req.Resource.Run != "" && req.Resource.Run != id && !allowChildren {
					return errors.New("not yours")
				}
				return nil
			},
		})
		rec := do(t, hd, "GET", "/runs/"+string(id), "")
		var d admin.RunDetail
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &d) != nil {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		return d
	}
	if d := only(true); len(d.Children) != 1 || d.ChildrenTotal != 1 {
		t.Fatalf("allowed: children %+v total %d", d.Children, d.ChildrenTotal)
	}
	if d := only(false); len(d.Children) != 0 || d.ChildrenTotal != 1 {
		t.Fatalf("refused: children %+v total %d", d.Children, d.ChildrenTotal)
	}
}

// A later page of calls carries only the calls.
func TestLaterPageCallsOnly(t *testing.T) {
	_, a, id := changedRun(t)
	h := admin.NewHandler(a, (&allowAll{}).auth())
	var d admin.RunDetail
	if err := json.Unmarshal(do(t, h, "GET", "/runs/"+string(id)+"?calls_from=1", "").Body.Bytes(), &d); err != nil {
		t.Fatal(err)
	}
	if d.Advice != nil || d.Untaken != nil || len(d.Calls) == 0 {
		t.Fatalf("later page: advice %v untaken %v calls %d", d.Advice, d.Untaken, len(d.Calls))
	}
	if err := json.Unmarshal(do(t, h, "GET", "/runs/"+string(id), "").Body.Bytes(), &d); err != nil || d.Advice == nil {
		t.Fatalf("first page has no advice: %v", err)
	}
}

// A reset sent with the attempt its preview saw is refused (409) once the
// run moved on; an empty keepCompensated is refused as the journal does.
func TestResetChecksPreview(t *testing.T) {
	_, a, id := changedRun(t)
	h := admin.NewHandler(a, (&allowAll{}).auth())
	var p admin.ResetPlan
	if err := json.Unmarshal(do(t, h, "GET", "/runs/"+string(id)+"/reset-plan?from=~start", "").Body.Bytes(), &p); err != nil || p.Run.Attempt < 1 {
		t.Fatalf("plan %+v %v", p, err)
	}
	stale, _ := json.Marshal(map[string]any{"from": "~start", "attempt": p.Run.Attempt + 1, "generation": p.Run.Generation})
	if rec := do(t, h, "POST", "/runs/"+string(id)+"/reset", string(stale)); rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "moved on") {
		t.Fatalf("a stale reset answered %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "POST", "/runs/"+string(id)+"/reset", `{"from":"~start","keepCompensated":[]}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("an empty keepCompensated answered %d %s", rec.Code, rec.Body)
	}
	ok, _ := json.Marshal(map[string]any{"from": "~start", "attempt": p.Run.Attempt, "generation": p.Run.Generation})
	if rec := do(t, h, "POST", "/runs/"+string(id)+"/reset", string(ok)); rec.Code != http.StatusOK {
		t.Fatalf("the previewed reset answered %d %s", rec.Code, rec.Body)
	}
}

// Filters with an empty label value, and a prune over MaxPrune, are
// refused; prune's count reaches Authorize; a route that names its resource
// is authorized before its body is read.
func TestRequestLimits(t *testing.T) {
	_, a, id := changedRun(t)
	allow := &allowAll{}
	h := admin.NewHandler(a, allow.auth())
	for _, c := range []struct{ method, path, body string }{
		{"POST", "/runs/resume", `{"labels":{"nosuch":""}}`},
		{"POST", "/runs/cancel", `{"labels":{"team":""}}`},
		{"GET", "/runs?label=team%3D", ""},
		{"POST", "/runs/prune", `{"before":"2026-11-01T00:00:00Z","limit":10001}`},
	} {
		if rec := do(t, h, c.method, c.path, c.body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s %s %s answered %d", c.method, c.path, c.body, rec.Code)
		}
	}
	if got := allow.seen[len(allow.seen)-1].Resource; got.Limit != 10001 {
		t.Errorf("prune resource %+v", got)
	}
	deny := admin.NewHandler(a, admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(context.Context, admin.Request[user]) error { return errors.New("no") },
	})
	for _, p := range []string{"/runs/" + string(id) + "/cancel", "/runs/" + string(id) + "/resume", "/schedules/order/nightly/trigger", "/schedules/order/nightly/pause"} {
		if rec := do(t, deny, "POST", p, `{"not":"read"}`); rec.Code != http.StatusForbidden {
			t.Errorf("%s with a bad body and no right answered %d", p, rec.Code)
		}
	}
}
