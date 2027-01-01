package admin_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// route is one route of the API with a request it takes and its action.
type route struct {
	method, path, body string
	action             admin.Action
}

// routesFor are every route, for a run id and the schedule order/nightly.
func routesFor(id workflow.RunID) []route {
	r := "/runs/" + string(id)
	return []route{
		{"GET", "/features", "", admin.ActionFeatures},
		{"GET", "/runs", "", admin.ActionListRuns},
		{"GET", "/failures", "", admin.ActionListFailures},
		{"GET", "/changed", "", admin.ActionListChanged},
		{"GET", r, "", admin.ActionShowRun},
		{"GET", r + "/reset-points", "", admin.ActionPlanReset},
		{"GET", r + "/reset-plan?from=~start", "", admin.ActionPlanReset},
		{"POST", r + "/send", `{"signal":"approve","value":true}`, admin.ActionSend},
		{"POST", r + "/move", `{"version":1}`, admin.ActionMoveRun},
		{"POST", r + "/resume", `{}`, admin.ActionResumeRun},
		{"POST", r + "/reset", `{"from":"~start"}`, admin.ActionResetRun},
		{"POST", "/runs/cancel", `{"flow":"order","dryRun":true}`, admin.ActionCancelRuns},
		{"POST", "/runs/resume", `{"flow":"order","dryRun":true}`, admin.ActionResumeRuns},
		{"POST", "/runs/prune", `{"before":"2026-11-01T00:00:00Z","limit":10}`, admin.ActionPruneRuns},
		{"GET", "/pauses", "", admin.ActionListPauses},
		{"POST", "/pause", `{"queue":"mail"}`, admin.ActionPause},
		{"POST", "/resume", `{"queue":"mail"}`, admin.ActionUnpause},
		{"GET", "/queues", "", admin.ActionQueues},
		{"GET", "/schedules", "", admin.ActionListSchedules},
		{"GET", "/schedules/order/nightly", "", admin.ActionShowSchedule},
		{"POST", "/schedules/order/nightly/pause", `{}`, admin.ActionPauseSchedule},
		{"POST", "/schedules/order/nightly/resume", `{}`, admin.ActionResumeSchedule},
		{"POST", "/schedules/order/nightly/trigger", `{}`, admin.ActionTriggerSchedule},
		{"GET", "/nodes", "", admin.ActionListNodes},
		{"GET", "/versions", "", admin.ActionVersions},
		{"GET", "/flows/order/version", "", admin.ActionShowFlowVersion},
		{"POST", "/flows/order/version", `{"mode":"follow"}`, admin.ActionSetFlowVersion},
		{"GET", "/health", "", admin.ActionHealth},
		{"POST", r + "/cancel", `{}`, admin.ActionCancelRun},
		{"DELETE", "/schedules/order/nightly", "", admin.ActionDeleteSchedule},
		{"GET", "/", "", admin.ActionUI},
		{"GET", "/ui", "", admin.ActionUI},
		{"GET", "/ui/", "", admin.ActionUI},
		{"GET", "/ui/app.js", "", admin.ActionUI},
		{"GET", "/ui/app.css", "", admin.ActionUI},
	}
}

// do sends one request to h.
func do(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, rd)
	if method == "POST" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// errCode is the API error code of a response.
func errCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var e struct {
		Error struct{ Code, Message string } `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
		t.Fatalf("not an error body: %q", rec.Body.String())
	}
	return e.Error.Code
}

type user struct{ Name string }

// allowAll lets anyone do anything, and records the actions asked.
type allowAll struct {
	mu   sync.Mutex
	seen []admin.Request[user]
}

func (a *allowAll) auth() admin.Auth[user] {
	return admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{Name: "ops"}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			a.mu.Lock()
			defer a.mu.Unlock()
			a.seen = append(a.seen, req)
			return nil
		},
		Name: func(u user) string { return u.Name },
	}
}

// scheduledWorld is a world with the schedule order/nightly.
func scheduledWorld(t *testing.T) *world {
	wd := newWorld(t)
	wd.scheds = []workflow.ScheduleDef{workflow.Schedule(orderV1, "nightly", cron.Spec{Expr: "0 3 * * *"}, order{ID: "nightly"})}
	return wd
}

// The zero Auth, or one with a nil half, refuses every route, known or not.
func TestClosedByDefault(t *testing.T) {
	_, a, id := changedRun(t)
	cases := map[string]admin.Auth[user]{
		"zero":         {},
		"no authorize": {Identify: func(*http.Request) (user, error) { return user{}, nil }},
		"no identify":  {Authorize: func(context.Context, admin.Request[user]) error { return nil }},
	}
	for name, auth := range cases {
		h := newHandler(t, a, auth)
		for _, r := range append(routesFor(id), route{"GET", "/no/such/route", "", ""}) {
			rec := do(t, h, r.method, r.path, r.body)
			if rec.Code != http.StatusForbidden || errCode(t, rec) != admin.CodeForbidden {
				t.Errorf("%s: %s %s answered %d %s", name, r.method, r.path, rec.Code, rec.Body)
			}
		}
	}
}

// Identify's error or panic is 401 on every route; Authorize's error or
// panic is 403, and Authorize is asked the route's own action. A route about
// one run first asks whether the caller may see it: refused, the run is not
// found (404), exactly as a run that does not exist.
func TestAuthRefuses(t *testing.T) {
	_, a, id := changedRun(t)
	anon := newHandler(t, a, admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{}, errors.New("no session") },
		Authorize: func(context.Context, admin.Request[user]) error { return nil },
	})
	panicky := newHandler(t, a, admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { panic("boom") },
		Authorize: func(context.Context, admin.Request[user]) error { return nil },
	})
	var asked []admin.Action
	deny := newHandler(t, a, admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{Name: "eve"}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			asked = append(asked, req.Action)
			return errors.New("no")
		},
	})
	denyPanic := newHandler(t, a, admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(context.Context, admin.Request[user]) error { panic("boom") },
	})
	for _, r := range routesFor(id) {
		for name, h := range map[string]http.Handler{"anonymous": anon, "identify panics": panicky} {
			if rec := do(t, h, r.method, r.path, r.body); rec.Code != http.StatusUnauthorized {
				t.Errorf("%s: %s %s answered %d", name, r.method, r.path, rec.Code)
			}
		}
		want, first := http.StatusForbidden, r.action
		if strings.HasPrefix(r.path, "/runs/"+string(id)) {
			want, first = http.StatusNotFound, admin.ActionShowRun
		}
		asked = nil
		if rec := do(t, deny, r.method, r.path, r.body); rec.Code != want {
			t.Errorf("denied: %s %s answered %d", r.method, r.path, rec.Code)
		}
		if len(asked) != 1 || asked[0] != first {
			t.Errorf("%s %s asked %v, want %s", r.method, r.path, asked, first)
		}
		if rec := do(t, denyPanic, r.method, r.path, r.body); rec.Code != want {
			t.Errorf("authorize panics: %s %s answered %d", r.method, r.path, rec.Code)
		}
	}
	// Nothing changed: the run is still changed.
	d, err := a.Run(context.Background(), id)
	if err != nil || d.Status != workflow.StatusChanged {
		t.Fatalf("after refusals: %v %v", d.Status, err)
	}
}

// Every route answers with an allow-all Auth, in order, on a changed run and
// a schedule; /nodes is 501 on a backend that keeps no workers.
func TestEveryRoute(t *testing.T) {
	wd, a, id := changedRunIn(t, scheduledWorld(t))
	allow := &allowAll{}
	h := newHandler(t, a, allow.auth())
	want := map[string]int{"GET /": http.StatusFound, "GET /ui": http.StatusFound}
	if ok, _ := a.Supports(admin.OpNodes); !ok {
		want["GET /nodes"] = http.StatusNotImplemented
	}
	// A route about one run first asks whether the caller may see it; a
	// list asks it of each row; a change asks it again for its answer.
	for _, r := range routesFor(id) {
		allow.seen = nil
		rec := do(t, h, r.method, r.path, looked(t, a, r.path, r.body))
		code := want[r.method+" "+r.path]
		if code == 0 {
			code = http.StatusOK
		}
		if rec.Code != code {
			t.Errorf("%s %s answered %d, want %d: %s", r.method, r.path, rec.Code, code, rec.Body)
		}
		wd.idle()
		asked := false
		for _, s := range allow.seen {
			asked = asked || s.Action == r.action
			if s.Action != r.action && s.Action != admin.ActionShowRun {
				t.Errorf("%s %s asked %s", r.method, r.path, s.Action)
			}
		}
		if !asked {
			t.Errorf("%s %s asked %+v, want %s", r.method, r.path, allow.seen, r.action)
			continue
		}
		if strings.HasPrefix(r.path, "/runs/"+string(id)) {
			if s := allow.seen[0]; s.Action != admin.ActionShowRun || s.Resource.Run != id || s.Resource.Flow != "order" {
				t.Errorf("%s %s: the first ask %+v", r.method, r.path, s)
			}
		}
	}
	// Every action is used by a route.
	used := map[admin.Action]bool{}
	for _, r := range routesFor(id) {
		used[r.action] = true
	}
	for _, act := range admin.Actions {
		if !used[act] {
			t.Errorf("action %s has no route in the test", act)
		}
	}
}

// The changed run's error and advice are in the API's answers.
func TestChangedInAPI(t *testing.T) {
	_, a, id := changedRun(t)
	h := newHandler(t, a, (&allowAll{}).auth())
	rec := do(t, h, "GET", "/changed", "")
	var p admin.Page
	if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil || len(p.Runs) != 1 || p.Runs[0].Error == nil {
		t.Fatalf("GET /changed: %s", rec.Body)
	}
	if !strings.Contains(p.Runs[0].Error.Message, "reserve#0 was saved as a run, the code now makes a sleep") {
		t.Fatalf("the error: %q", p.Runs[0].Error.Message)
	}
	rec = do(t, h, "GET", "/runs/"+string(id), "")
	var d admin.RunDetail
	if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil {
		t.Fatal(err)
	}
	if d.Status != workflow.StatusChanged || d.Error == nil || d.Advice == nil || len(d.Advice.Steps) < 4 || len(d.Calls) == 0 {
		t.Fatalf("GET /runs/{id}: %s", rec.Body)
	}
}

// Writes need a JSON content type; a body too large or not the route's
// shape is refused; an unknown filter value is 400.
func TestRequestChecks(t *testing.T) {
	_, a, id := changedRun(t)
	h := newHandler(t, a, (&allowAll{}).auth(), admin.WithMaxBody(64))
	req := httptest.NewRequest("POST", "/runs/"+string(id)+"/cancel", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "text/plain")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("a text/plain write answered %d", rec.Code)
	}
	if rec := do(t, h, "POST", "/runs/"+string(id)+"/send", `{"signal":"approve","value":"`+strings.Repeat("x", 100)+`"}`); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("a large body answered %d", rec.Code)
	}
	if rec := do(t, h, "POST", "/runs/"+string(id)+"/move", `{"versio":2}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("an unknown field answered %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/runs?status=weird", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("an unknown status answered %d", rec.Code)
	}
	if rec := do(t, h, "POST", "/runs/cancel", `{}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("a bulk cancel with no filter answered %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/runs/r_nope", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("an unknown run answered %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/ui/secret.txt", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("an unknown UI file answered %d", rec.Code)
	}
}

// Payloads stay out of every answer unless the Admin shows them.
func TestPayloadsHidden(t *testing.T) {
	for _, show := range []bool{false, true} {
		var opts []admin.Option
		if show {
			opts = append(opts, admin.WithPayloads())
		}
		wd, _, id := changedRun(t, opts...)
		// The run ends done on the old body, so it has an output too.
		wd.serve(orderV1)
		a := admin.New(wd.eng, opts...)
		if err := a.Resume(wd.ctx, id); err != nil {
			t.Fatal(err)
		}
		wd.idle()
		h := newHandler(t, a, (&allowAll{}).auth())
		var d admin.RunDetail
		if err := json.Unmarshal(do(t, h, "GET", "/runs/"+string(id), "").Body.Bytes(), &d); err != nil {
			t.Fatal(err)
		}
		if d.Status != workflow.StatusDone || (len(d.Output) > 0) != show || (len(d.Input) > 0) != show {
			t.Fatalf("WithPayloads %v: status %s, output %s, input %s", show, d.Status, d.Output, d.Input)
		}
		var all bytes.Buffer
		for _, p := range []string{"/runs", "/changed", "/runs/" + string(id)} {
			all.Write(do(t, h, "GET", p, "").Body.Bytes())
		}
		has := strings.Contains(all.String(), "secret-reservation-o-1") && strings.Contains(all.String(), `"o-1"`)
		if has != show {
			t.Fatalf("payloads shown %v with WithPayloads %v: %s", has, show, all.String())
		}
	}
}

// A backend error is logged and answered as a bare 500.
func TestInternalErrorsHidden(t *testing.T) {
	wd := newWorld(t)
	wd.serve(orderV1)
	var logs bytes.Buffer
	h := newHandler(t, admin.New(engineOver(wd, leaky{wd.be})), (&allowAll{}).auth(),
		admin.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	rec := do(t, h, "GET", "/runs/r_any", "")
	if rec.Code != http.StatusInternalServerError || errCode(t, rec) != admin.CodeInternal {
		t.Fatalf("answered %d %s", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "hunter2") || !strings.Contains(logs.String(), "hunter2") {
		t.Fatalf("body %q, log %q", rec.Body, logs.String())
	}
}

// An operation the backend cannot do is refused with the ability it lacks.
func TestUnsupported(t *testing.T) {
	wd := newWorld(t)
	a := admin.New(engineOver(wd, bare{wd.be}))
	h := newHandler(t, a, (&allowAll{}).auth())
	for _, p := range []string{"/runs", "/changed", "/queues", "/schedules", "/pauses", "/flows/order/version"} {
		rec := do(t, h, "GET", p, "")
		if rec.Code != http.StatusNotImplemented || errCode(t, rec) != admin.CodeUnsupported {
			t.Errorf("GET %s answered %d %s", p, rec.Code, rec.Body)
		}
	}
	_, err := a.Runs(context.Background(), engineQuery())
	var ue *admin.UnsupportedError
	if !errors.As(err, &ue) || ue.Missing != "query" || !errors.Is(err, workflow.ErrUnsupported) {
		t.Fatalf("Runs on a bare backend: %v", err)
	}
	for _, o := range a.Features().Operations {
		if o.Operation == admin.OpRun && !o.Supported || o.Operation == admin.OpRuns && o.Supported {
			t.Errorf("feature %+v", o)
		}
	}
}

// Every write, allowed or refused, reaches the audit with its status; reads
// do not.
func TestAudit(t *testing.T) {
	_, a, id := changedRun(t)
	var got []admin.AuditEntry
	sink := func(_ context.Context, e admin.AuditEntry) { got = append(got, e) }
	h := newHandler(t, a, (&allowAll{}).auth(), admin.WithAudit(sink))
	do(t, h, "GET", "/runs", "")
	do(t, h, "POST", "/runs/"+string(id)+"/move", `{"version":7}`)
	deny := newHandler(t, a, admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{Name: "eve"}, nil },
		Authorize: func(context.Context, admin.Request[user]) error { return errors.New("no") },
	}, admin.WithAudit(sink))
	do(t, deny, "POST", "/runs/"+string(id)+"/cancel", `{}`)
	do(t, h, "POST", "/runs/"+string(id)+"/move", `{"versio":7}`)
	req := httptest.NewRequest("POST", "/pause", strings.NewReader(`{"queue":"q"}`))
	req.Header.Set("Content-Type", "text/plain")
	h.ServeHTTP(httptest.NewRecorder(), req)
	if len(got) != 4 {
		t.Fatalf("audit %+v", got)
	}
	if got[2].Action != "" || got[2].Status != http.StatusBadRequest || got[2].Path != "/runs/"+string(id)+"/move" || got[2].Method != "POST" {
		t.Errorf("bad body entry %+v", got[2])
	}
	if got[3].Action != "" || got[3].Status != http.StatusUnsupportedMediaType || got[3].Path != "/pause" {
		t.Errorf("not JSON entry %+v", got[3])
	}
	if got[0].Action != admin.ActionMoveRun || !got[0].Allowed || got[0].Status != http.StatusBadRequest || got[0].Err == "" || got[0].Resource.Version != 7 {
		t.Errorf("move entry %+v", got[0])
	}
	if got[1].Action != admin.ActionCancelRun || got[1].Allowed || got[1].Status != http.StatusNotFound || got[1].Who.(user).Name != "eve" {
		t.Errorf("cancel entry %+v", got[1])
	}
}

// The UI is served with its strict policy, and the bare page carries no
// inline script.
func TestUIHeaders(t *testing.T) {
	_, a, _ := changedRun(t)
	h := newHandler(t, a, (&allowAll{}).auth())
	rec := do(t, h, "GET", "/ui/", "")
	csp := rec.Header().Get("Content-Security-Policy")
	const want = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
	if rec.Code != 200 || csp != want {
		t.Fatalf("UI page: %d %q", rec.Code, csp)
	}
	if strings.Contains(rec.Body.String(), "<script>") || strings.Contains(rec.Body.String(), "onclick") {
		t.Fatal("the page holds inline script")
	}
	if rec := do(t, h, "GET", "/", ""); rec.Header().Get("Location") != "ui/" {
		t.Fatalf("redirect to %q", rec.Header().Get("Location"))
	}
	js := do(t, h, "GET", "/ui/app.js", "").Body.String()
	if strings.Contains(js, "innerHTML") || strings.Contains(js, "eval(") {
		t.Fatal("the script writes HTML or evaluates code")
	}
}

// On a phone a table is wider than the screen: it scrolls in its own box, and the page stays still.
func TestUIKeepsWideTablesInABox(t *testing.T) {
	h := newHandler(t, admin.New(newWorld(t).serve(twoBills)), (&allowAll{}).auth())
	js, css := do(t, h, "GET", "/ui/app.js", "").Body.String(), do(t, h, "GET", "/ui/app.css", "").Body.String()
	if strings.Count(js, "el('table'") != 1 || !strings.Contains(js, "el('div', { class: 'wide' }, el('table'") || !strings.Contains(css, ".wide { overflow-x: auto; }") {
		t.Error("a table of the page has no box that scrolls")
	}
}

// bare offers only the base Backend: every optional ability is missing.
type bare struct{ backend.Backend }

// leaky is the memory backend whose Get fails with a detail the client must
// never see.
type leaky struct{ *memory.Backend }

func (leaky) Get(context.Context, workflow.RunRef) (backend.RunRow, error) {
	return backend.RunRow{}, errors.New("dial db: password hunter2 refused")
}

// engineOver is an engine on be with the world's clock; it serves nothing.
func engineOver(wd *world, be backend.Backend) *engine.Engine {
	return engine.New(be, engine.Clock(wd.clock), engine.Node("node-b"))
}

func engineQuery() backend.RunQuery { return backend.RunQuery{Flow: "order"} }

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
