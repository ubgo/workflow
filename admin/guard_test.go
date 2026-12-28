package admin_test

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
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
	p, err := eng.Query(wd.ctx, engine.RunQuery{Flow: flow})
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

// The guard for the whole class: in every scenario, no answer of any read
// or write route about the run the caller may see names the run it may
// not see, in any field, text or payload.
func TestHiddenRunNeverNamed(t *testing.T) {
	for _, gc := range guardCases(t) {
		t.Run(gc.name, func(t *testing.T) {
			h := admin.NewHandler(gc.a, admin.Auth[user]{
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
			reads := []string{run, run + "?calls_from=1", run + "/reset-plan?from=~start", run + "/reset-plan?from=sub%230",
				"/runs?flow=" + flow, "/failures?flow=" + flow, "/changed?flow=" + flow,
				"/schedules", "/queues", "/pauses", "/nodes", "/versions", "/health", "/features"}
			for _, p := range reads {
				checkHidden(t, h, "GET", p, "", gc.hidden)
			}
			writes := []struct{ path, body string }{
				{run + "/resume", `{}`},
				{run + "/reset", `{"from":"~start"}`},
				{run + "/reset", `{"from":"sub#0"}`},
				{run + "/send", `{"signal":"approve","value":true}`},
				{run + "/move", `{"version":1}`},
				{"/runs/resume", `{"flow":"` + gc.shownFlow + `"}`},
				{run + "/cancel", `{}`},
				{"/runs/cancel", `{"flow":"` + gc.shownFlow + `"}`},
			}
			for _, wr := range writes {
				checkHidden(t, h, "POST", wr.path, wr.body, gc.hidden)
			}
			checkHidden(t, h, "GET", run, "", gc.hidden) // after the writes
		})
	}
}

// checkHidden fails when the answer names hidden anywhere.
func checkHidden(t *testing.T, h http.Handler, method, path, body string, hidden workflow.RunID) {
	t.Helper()
	rec := do(t, h, method, path, body)
	if strings.Contains(rec.Body.String(), string(hidden)) {
		t.Errorf("%s %s %s answered %d naming the hidden run %s: %s", method, path, body, rec.Code, hidden, rec.Body)
	}
}
