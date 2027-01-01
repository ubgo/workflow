package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/ubgo/workflow/admin"
)

// A run's action carries the run's flow and labels, so Authorize can scope
// a caller. A caller who may not see the run gets 404 and changes nothing;
// one who may see it but not act on it gets 403.
func TestRunScope(t *testing.T) {
	wd, a, id := changedRun(t)
	var seen []admin.Request[user]
	mayShow := false
	h := newHandler(t, a, admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{Name: "ops"}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			seen = append(seen, req)
			if req.Action == admin.ActionShowRun && !mayShow || req.Action == admin.ActionMoveRun {
				return errors.New("no")
			}
			return nil
		},
	})
	rec := do(t, h, "POST", "/runs/"+string(id)+"/move", `{"version":1}`)
	if rec.Code != http.StatusNotFound || strings.TrimSpace(rec.Body.String()) != `{"error":{"code":"not_found","message":"no such run"}}` {
		t.Fatalf("a caller who may not see the run got %d %s", rec.Code, rec.Body)
	}
	if len(seen) != 1 || seen[0].Action != admin.ActionShowRun {
		t.Fatalf("asked %+v", seen)
	}
	if r := seen[0].Resource; r.Run != id || r.Flow != "order" || r.Labels["team"] != "shop" {
		t.Fatalf("show resource %+v", r)
	}
	missing := do(t, h, "POST", "/runs/r_00000000000000000000000000000000/move", `{"version":1}`)
	if missing.Code != rec.Code || missing.Body.String() != rec.Body.String() {
		t.Fatalf("a missing run %d %s, a hidden one %d %s", missing.Code, missing.Body, rec.Code, rec.Body)
	}
	mayShow, seen = true, nil
	if rec := do(t, h, "POST", "/runs/"+string(id)+"/move", `{"version":1}`); rec.Code != http.StatusForbidden {
		t.Fatalf("a caller who may see but not move the run got %d %s", rec.Code, rec.Body)
	}
	if len(seen) != 2 || seen[1].Action != admin.ActionMoveRun {
		t.Fatalf("asked %+v", seen)
	}
	if r := seen[1].Resource; r.Run != id || r.Flow != "order" || r.Labels["team"] != "shop" || r.Version != 1 {
		t.Fatalf("move resource %+v", r)
	}
	wd.idle()
	allow := newHandler(t, a, (&allowAll{}).auth())
	rec = do(t, allow, "POST", "/runs/"+string(id)+"/cancel", `{}`)
	var done struct {
		OK  bool       `json:"ok"`
		Run *admin.Run `json:"run"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &done); err != nil || !done.OK || done.Run == nil || done.Run.ID != id {
		t.Fatalf("a caller who may read it: %d %s", rec.Code, rec.Body)
	}
}

// Labels stay out of every answer unless the Admin shows them; a label
// filter still works.
func TestLabelsHidden(t *testing.T) {
	for _, show := range []bool{false, true} {
		var opts []admin.Option
		if show {
			opts = append(opts, admin.WithLabels())
		}
		_, a, id := changedRun(t, opts...)
		h := newHandler(t, a, (&allowAll{}).auth())
		var all strings.Builder
		for _, p := range []string{"/runs?label=team%3Dshop", "/changed", "/runs/" + string(id)} {
			rec := do(t, h, "GET", p, "")
			if rec.Code != http.StatusOK {
				t.Fatalf("%s: %d", p, rec.Code)
			}
			all.WriteString(rec.Body.String())
		}
		if has := strings.Contains(all.String(), `"team":"shop"`); has != show {
			t.Fatalf("labels shown %v with WithLabels %v: %s", has, show, all.String())
		}
		var p admin.Page
		if err := json.Unmarshal(do(t, h, "GET", "/runs?label=team%3Dshop", "").Body.Bytes(), &p); err != nil || len(p.Runs) != 1 {
			t.Fatalf("label filter: %v %+v", err, p)
		}
	}
}

// The run detail pages its calls.
func TestCallsPaged(t *testing.T) {
	_, a, id := changedRun(t)
	h := newHandler(t, a, (&allowAll{}).auth())
	get := func(q string) admin.RunDetail {
		rec := do(t, h, "GET", "/runs/"+string(id)+q, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", q, rec.Code, rec.Body)
		}
		var d admin.RunDetail
		if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
			t.Fatal(err)
		}
		return d
	}
	full := get("")
	if full.CallsTotal < 2 || len(full.Calls) != full.CallsTotal || full.CallsNext != 0 {
		t.Fatalf("first page: total %d, %d calls, next %d", full.CallsTotal, len(full.Calls), full.CallsNext)
	}
	one := get("?calls_limit=1")
	if len(one.Calls) != 1 || one.CallsNext != 1 || one.Calls[0].Key != full.Calls[0].Key {
		t.Fatalf("page of one: %+v next %d", one.Calls, one.CallsNext)
	}
	two := get("?calls_from=1&calls_limit=1")
	if len(two.Calls) != 1 || two.CallsFrom != 1 || two.Calls[0].Key != full.Calls[1].Key {
		t.Fatalf("second page: %+v", two.Calls)
	}
	if rec := do(t, h, "GET", "/runs/"+string(id)+"?calls_from=-1", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("a negative page answered %d", rec.Code)
	}
	for range 50 { // of two bad values the same one is named each time
		if rec := do(t, h, "GET", "/runs/"+string(id)+"?calls_limit=x&calls_from=x", ""); !strings.Contains(rec.Body.String(), "calls_from is not a count") {
			t.Fatalf("two bad values: %s", rec.Body)
		}
	}
	if d := get("?calls_from=999"); len(d.Calls) != 0 || d.CallsTotal != full.CallsTotal {
		t.Fatalf("past the end: %+v", d.Calls)
	}
}
