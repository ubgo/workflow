package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
)

// pfail calls failing (flow charge) as a child: the child fails, then the
// parent.
var pfail = workflow.Define("pfail", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Call(ctx, "sub", failing, in)
})

// guardCase is a parent and child pair in some end state; hide names which
// of the two the caller may not see.
type guardCase struct {
	name          string
	hidden, shown workflow.RunID
	shownFlow     string
	a             *admin.Admin
}

// onlyRun returns the one run of flow.
func onlyRun(t *testing.T, eng *engine.Engine, wd *world, flow string) workflow.RunID {
	t.Helper()
	p, err := eng.Query(wd.ctx, backend.RunQuery{Flow: flow})
	if err != nil || len(p.Runs) != 1 {
		t.Fatalf("runs of %s: %+v %v", flow, p, err)
	}
	return p.Runs[0].ID
}

// guardCases builds every scenario where one run's answers could name a
// related run: a failed child and its failed parent (each hidden in turn),
// a parent cancelled with its waiting child, a child that stopped as
// changed and the parent it stopped.
func guardCases(t *testing.T) []guardCase {
	opts := []admin.Option{admin.WithPayloads(), admin.WithLabels()}
	var out []guardCase

	wd := newWorld(t)
	eng := wd.serve(pfail, failing)
	if _, err := pfail.Start(wd.ctx, eng, order{ID: "f-1"}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	p, c := onlyRun(t, eng, wd, "pfail"), onlyRun(t, eng, wd, "charge")
	a := admin.New(eng, opts...)
	out = append(out, guardCase{"failed child, parent hidden", p, c, "charge", a}, guardCase{"failed child, child hidden", c, p, "pfail", a})

	wd = newWorld(t)
	eng = wd.serve(parent, orderV1)
	if _, err := parent.Start(wd.ctx, eng, order{ID: "c-1"}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	p, c = onlyRun(t, eng, wd, "parent"), onlyRun(t, eng, wd, "order")
	if err := eng.Cancel(wd.ctx, workflow.RunRef{ID: p}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	out = append(out, guardCase{"cancelled parent, child hidden", c, p, "parent", admin.New(eng, opts...)})

	wd = newWorld(t)
	eng = wd.serve(parent, orderV1)
	if _, err := parent.Start(wd.ctx, eng, order{ID: "x-1"}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	p, c = onlyRun(t, eng, wd, "parent"), onlyRun(t, eng, wd, "order")
	wd.serve(parent, orderEdited)
	a = admin.New(wd.eng, opts...)
	if err := a.Send(wd.ctx, c, approve.Name(), []byte("true"), ""); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	out = append(out, guardCase{"changed child, child hidden", c, p, "parent", a}, guardCase{"changed child, parent hidden", p, c, "order", a})
	return out
}

// The guard for the rule on hidden runs. In every scenario a caller who
// may see one run of a parent and child pair but not the other gets:
//   - from every read and write route about the run it may see, no run id
//     field (Children, Advice, Parent, ChangedBy, list rows, a cursor, a
//     schedule's LastRun, a change's answer) that names the hidden run, and
//     no error message that names it; the run's own recorded history may
//     carry the hidden run's data (rule 1), so texts and payloads of a
//     successful answer are not searched;
//   - from every route about the hidden run, the same 404 as a run that
//     does not exist.
func TestHiddenRunLinks(t *testing.T) {
	for _, gc := range guardCases(t) {
		t.Run(gc.name, func(t *testing.T) {
			h := newHandler(t, gc.a, admin.Auth[user]{
				Identify: func(*http.Request) (user, error) { return user{}, nil },
				Authorize: func(_ context.Context, req admin.Request[user]) error {
					if req.Resource.Run == gc.hidden {
						return errors.New("not yours")
					}
					return nil
				},
			})
			run := "/runs/" + url.PathEscape(string(gc.shown))
			flow := url.QueryEscape(gc.shownFlow)
			type route struct {
				method, path, body string
				into               func() any
			}
			detail := func() any { return new(admin.RunDetail) }
			plan := func() any { return new(admin.ResetPlan) }
			page := func() any { return new(admin.Page) }
			done := func() any { return new(struct{ Run *admin.Run }) }
			routes := []route{
				{"GET", run, "", detail}, {"GET", run + "?calls_from=1", "", detail},
				{"GET", run + "/reset-plan?from=~start", "", plan}, {"GET", run + "/reset-plan?from=sub%230", "", plan},
				{"GET", "/runs?flow=" + flow, "", page}, {"GET", "/failures?flow=" + flow, "", page}, {"GET", "/changed?flow=" + flow, "", page},
				{"GET", "/runs", "", page}, {"GET", "/runs?limit=1", "", page}, {"GET", "/failures", "", page}, {"GET", "/changed", "", page},
				{"GET", "/schedules", "", func() any { return new(struct{ Schedules []admin.Schedule }) }},
				{"GET", "/queues", "", nil}, {"GET", "/pauses", "", nil}, {"GET", "/nodes", "", nil}, {"GET", "/versions", "", nil},
				{"GET", "/health", "", nil}, {"GET", "/features", "", nil},
				{"POST", run + "/resume", `{}`, done},
				{"POST", run + "/reset", `{"from":"~start"}`, done},
				{"POST", run + "/reset", `{"from":"sub#0"}`, done},
				{"POST", run + "/send", `{"signal":"approve","value":true}`, done},
				{"POST", run + "/move", `{"version":1}`, done},
				{"POST", "/runs/resume", `{"flow":"` + gc.shownFlow + `"}`, nil},
				{"POST", run + "/cancel", `{}`, done},
				{"POST", "/runs/cancel", `{"flow":"` + gc.shownFlow + `"}`, nil},
				{"GET", run, "", detail}, // after the writes
			}
			for _, rt := range routes {
				checkLinks(t, h, rt.method, rt.path, rt.body, gc.hidden, rt.into)
			}
			hidden := "/runs/" + url.PathEscape(string(gc.hidden))
			missing := do(t, h, "GET", "/runs/r_00000000000000000000000000000000", "")
			for _, rt := range []route{
				{"GET", hidden, "", nil}, {"GET", hidden + "/reset-plan?from=~start", "", nil},
				{"POST", hidden + "/resume", `{}`, nil}, {"POST", hidden + "/cancel", `{}`, nil},
				{"POST", hidden + "/reset", `{"from":"~start"}`, nil}, {"POST", hidden + "/send", `{"signal":"approve","value":true}`, nil},
				{"POST", hidden + "/move", `{"version":1}`, nil},
			} {
				rec := do(t, h, rt.method, rt.path, rt.body)
				if rec.Code != http.StatusNotFound || rec.Body.String() != missing.Body.String() {
					t.Errorf("%s %s: %d %s, a missing run: %s", rt.method, rt.path, rec.Code, rec.Body, missing.Body)
				}
			}
		})
	}
}

// checkLinks fails when an answer links the hidden run: an error message
// or an answer without run fields that names it at all, or a run id field
// of a typed answer that holds it.
func checkLinks(t *testing.T, h http.Handler, method, path, body string, hidden workflow.RunID, into func() any) {
	t.Helper()
	rec := do(t, h, method, path, body)
	if rec.Code >= 400 || into == nil {
		if strings.Contains(rec.Body.String(), string(hidden)) {
			t.Errorf("%s %s %s answered %d naming the hidden run %s: %s", method, path, body, rec.Code, hidden, rec.Body)
		}
		return
	}
	v := into()
	if err := json.Unmarshal(rec.Body.Bytes(), v); err != nil {
		t.Fatalf("%s %s: %v %s", method, path, err, rec.Body)
	}
	if d, ok := v.(*admin.RunDetail); ok && d.Advice != nil { // advice is the admin's own text, not the run's history
		if b, _ := json.Marshal(d.Advice); strings.Contains(string(b), string(hidden)) {
			t.Errorf("%s %s: the advice names the hidden run %s: %s", method, path, hidden, b)
		}
	}
	for _, id := range runIDs(reflect.ValueOf(v)) {
		if id == hidden {
			t.Errorf("%s %s %s links the hidden run %s: %s", method, path, body, hidden, rec.Body)
		}
	}
}

// runIDs collects every workflow.RunID value in v.
func runIDs(v reflect.Value) []workflow.RunID {
	var out []workflow.RunID
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			out = runIDs(v.Elem())
		}
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				out = append(out, runIDs(v.Field(i))...)
			}
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			out = append(out, runIDs(v.Index(i))...)
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			out = append(out, runIDs(it.Key())...)
			out = append(out, runIDs(it.Value())...)
		}
	case reflect.String:
		if v.Type() == reflect.TypeOf(workflow.RunID("")) {
			out = append(out, workflow.RunID(v.String()))
		}
	}
	return out
}
