package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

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
				{"GET", run + "/reset-points", "", func() any { return new(struct{ Points []admin.ResetPoint }) }},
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
				checkLinks(t, h, rt.method, rt.path, looked(t, gc.a, rt.path, rt.body), gc.hidden, rt.into)
			}
			hidden := "/runs/" + url.PathEscape(string(gc.hidden))
			missing := do(t, h, "GET", "/runs/r_00000000000000000000000000000000", "")
			for _, rt := range []route{
				{"GET", hidden, "", nil}, {"GET", hidden + "/reset-plan?from=~start", "", nil},
				{"GET", hidden + "/reset-points", "", nil},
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

// visRun is one run of the visibility data set.
type visRun struct {
	id         workflow.RunID
	flow, team string
}

// visWorld starts four runs: a failed charge and a waiting order, each
// for team shop and team ops. Its worker has stopped, so a resumed charge
// stays queued: a live one could fail it again before the test looks, and
// the run would read as never acted on.
func visWorld(t *testing.T) (*world, *engine.Engine, []visRun) {
	wd := newWorld(t)
	eng := wd.serve(orderV1, failing)
	var runs []visRun
	for _, c := range []struct{ flow, team string }{{"charge", "shop"}, {"charge", "ops"}, {"order", "shop"}, {"order", "ops"}} {
		in := order{ID: c.flow + "-" + c.team}
		labels := workflow.Labels(map[string]string{"team": c.team})
		def := orderV1
		if c.flow == "charge" {
			def = failing
		}
		h, err := def.Start(wd.ctx, eng, in, labels)
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, visRun{h.Ref().ID, c.flow, c.team})
	}
	wd.idle()
	wd.stop()
	wd.stop = nil
	return wd, eng, runs
}

// The class guard for visibility: whatever Authorize scopes by (the run's
// id, its flow, its labels) and whether or not the Admin shows labels, a
// run the caller may not see is never shown, listed, counted, acted on or
// named, by a single read, any list (paged one row at a time), or a bulk
// action, dry or real.
func TestNoAnswerNamesAHiddenRun(t *testing.T) {
	type rule struct {
		name   string
		hidden func(r visRun) bool
		deny   func(res admin.Resource, ids map[workflow.RunID]bool) bool
	}
	rules := []rule{
		{"by id", func(r visRun) bool { return r.team == "shop" },
			func(res admin.Resource, ids map[workflow.RunID]bool) bool { return ids[res.Run] }},
		{"by flow", func(r visRun) bool { return r.flow == "charge" },
			func(res admin.Resource, _ map[workflow.RunID]bool) bool { return res.Flow == "charge" }},
		{"by label", func(r visRun) bool { return r.team == "shop" },
			func(res admin.Resource, _ map[workflow.RunID]bool) bool { return res.Labels["team"] == "shop" }},
	}
	for _, ru := range rules {
		for _, labels := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, labels %v", ru.name, labels), func(t *testing.T) {
				wd, eng, runs := visWorld(t)
				hiddenIDs := map[workflow.RunID]bool{}
				for _, r := range runs {
					if ru.hidden(r) {
						hiddenIDs[r.id] = true
					}
				}
				var opts []admin.Option
				if labels {
					opts = append(opts, admin.WithLabels())
				}
				a := admin.New(eng, opts...)
				h := newHandler(t, a, admin.Auth[user]{
					Identify: func(*http.Request) (user, error) { return user{}, nil },
					Authorize: func(_ context.Context, req admin.Request[user]) error {
						if req.Resource.Run != "" && ru.deny(req.Resource, hiddenIDs) {
							return errors.New("not yours")
						}
						return nil
					},
				}, admin.WithClock(wd.clock))
				noHidden := func(what, body string) {
					t.Helper()
					for id := range hiddenIDs {
						if strings.Contains(body, string(id)) {
							t.Errorf("%s names hidden run %s: %s", what, id, body)
						}
					}
				}
				missing := do(t, h, "GET", "/runs/r_00000000000000000000000000000000", "").Body.String()
				for _, r := range runs {
					rec := do(t, h, "GET", "/runs/"+string(r.id), "")
					if hiddenIDs[r.id] && (rec.Code != http.StatusNotFound || rec.Body.String() != missing) {
						t.Errorf("hidden %s/%s: %d %s", r.flow, r.team, rec.Code, rec.Body)
					}
					if !hiddenIDs[r.id] && rec.Code != http.StatusOK {
						t.Errorf("shown %s/%s: %d %s", r.flow, r.team, rec.Code, rec.Body)
					}
				}
				lists := map[string]func(visRun) bool{
					"/runs":                   func(visRun) bool { return true },
					"/runs?flow=order":        func(r visRun) bool { return r.flow == "order" },
					"/runs?flow=charge":       func(r visRun) bool { return r.flow == "charge" },
					"/failures":               func(r visRun) bool { return r.flow == "charge" },
					"/runs?status=waiting":    func(r visRun) bool { return r.flow == "order" },
					"/runs?label=team%3Dshop": func(r visRun) bool { return r.team == "shop" },
					"/runs?label=team%3Dops":  func(r visRun) bool { return r.team == "ops" },
					"/changed":                func(visRun) bool { return false },
				}
				for path, match := range lists {
					var want []workflow.RunID
					for _, r := range runs {
						if match(r) && !hiddenIDs[r.id] {
							want = append(want, r.id)
						}
					}
					got := pageAll(t, h, path, 1, noHidden)
					slices.Sort(want)
					slices.Sort(got)
					if !slices.Equal(got, want) {
						t.Errorf("%s listed %v, want %v", path, got, want)
					}
				}
				bulks := []struct {
					path, body string
					match      func(visRun) bool
				}{
					{"/runs/cancel", `{"flow":"order"}`, func(r visRun) bool { return r.flow == "order" }},
					{"/runs/cancel", `{"labels":{"team":"shop"}}`, func(r visRun) bool { return r.flow == "order" && r.team == "shop" }},
					{"/runs/resume", `{"flow":"charge"}`, func(r visRun) bool { return r.flow == "charge" }},
					{"/runs/resume", `{"statuses":["failed"]}`, func(r visRun) bool { return r.flow == "charge" }},
				}
				count := func(m func(visRun) bool) int {
					n := 0
					for _, r := range runs {
						if m(r) && !hiddenIDs[r.id] {
							n++
						}
					}
					return n
				}
				for _, b := range bulks {
					var res admin.Bulk
					rec := do(t, h, "POST", b.path, strings.TrimSuffix(b.body, "}")+`,"dryRun":true}`)
					noHidden("dry "+b.path, rec.Body.String())
					if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &res) != nil || res.Matched != count(b.match) {
						t.Errorf("dry %s %s: %d %s, want %d matched", b.path, b.body, rec.Code, rec.Body, count(b.match))
					}
				}
				before := map[workflow.RunID]backend.RunRow{}
				for _, r := range runs {
					row, err := eng.Get(wd.ctx, workflow.RunRef{ID: r.id})
					if err != nil {
						t.Fatal(err)
					}
					before[r.id] = row
				}
				for _, b := range []int{0, 2} { // real: cancel orders, resume charges
					var res admin.Bulk
					rec := do(t, h, "POST", bulks[b].path, bulks[b].body)
					noHidden("real "+bulks[b].path, rec.Body.String())
					if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &res) != nil || res.Changed != count(bulks[b].match) {
						t.Errorf("real %s %s: %d %s, want %d changed", bulks[b].path, bulks[b].body, rec.Code, rec.Body, count(bulks[b].match))
					}
				}
				for _, r := range runs {
					row, err := eng.Get(wd.ctx, workflow.RunRef{ID: r.id})
					if err != nil {
						t.Fatal(err)
					}
					b := before[r.id]
					acted := row.Status != b.Status || row.Attempt != b.Attempt || row.CancelAsked != b.CancelAsked
					if hiddenIDs[r.id] && acted {
						t.Errorf("hidden %s/%s was acted on: %s -> %s", r.flow, r.team, b.Status, row.Status)
					}
					if !hiddenIDs[r.id] && !acted {
						t.Errorf("shown %s/%s was not acted on: %s", r.flow, r.team, row.Status)
					}
				}
				checkCursors(t, h, runs)
				checkPrune(t, wd, eng, h, runs, hiddenIDs, noHidden)
			})
		}
	}
}

// pageAll reads every page of a list one row at a time and returns the ids
// listed (limit rows a page); check sees every answer.
func pageAll(t *testing.T, h http.Handler, path string, limit int, check func(what, body string)) []workflow.RunID {
	t.Helper()
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	var got []workflow.RunID
	after := ""
	for range 50 {
		var pg admin.Page
		rec := do(t, h, "GET", fmt.Sprintf("%s%slimit=%d&after=%s", path, sep, limit, url.QueryEscape(after)), "")
		check(path, rec.Body.String())
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &pg) != nil {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
		for _, r := range pg.Runs {
			got = append(got, r.ID)
		}
		if after != "" { // a cursor may be sent again: same rows
			var again admin.Page
			rec := do(t, h, "GET", fmt.Sprintf("%s%slimit=%d&after=%s", path, sep, limit, url.QueryEscape(after)), "")
			if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &again) != nil || !slices.Equal(pageIDs(again), pageIDs(pg)) {
				t.Fatalf("%s: a replayed cursor: %d %s", path, rec.Code, rec.Body)
			}
		}
		if pg.Next == "" {
			return got
		}
		if !strings.HasPrefix(string(pg.Next), "c.") {
			t.Fatalf("%s: next %q is not sealed", path, pg.Next)
		}
		after = string(pg.Next)
	}
	t.Fatalf("%s: no end after 50 pages", path)
	return nil
}

// A schedule trigger names the new run only to a caller who may see it.
func TestTriggerHidesRun(t *testing.T) {
	wd := scheduledWorld(t)
	eng := wd.serve(orderV1)
	wd.idle() // the schedule is saved by the worker
	h := newHandler(t, admin.New(eng), admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			if req.Action == admin.ActionShowRun {
				return errors.New("no reading")
			}
			return nil
		},
	})
	rec := do(t, h, "POST", "/schedules/order/nightly/trigger", `{}`)
	if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != `{"ok":true}` {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

// checkPrune proves a prune never removes a run the caller may not see.
// First only shown runs have ended (the bulk cancel ended the shown
// orders): a dry prune counts them, a real one removes them. Then the
// hidden runs that can be cancelled end too: a prune, dry or real, is
// refused without naming any, and removes nothing.
func checkPrune(t *testing.T, wd *world, eng *engine.Engine, h http.Handler, runs []visRun, hiddenIDs map[workflow.RunID]bool, noHidden func(what, body string)) {
	t.Helper()
	ended := func(hidden bool) []workflow.RunID {
		var out []workflow.RunID
		for _, r := range runs {
			row, err := eng.Get(wd.ctx, workflow.RunRef{ID: r.id})
			if err == nil && hiddenIDs[r.id] == hidden && (row.Status == workflow.StatusDone || row.Status == workflow.StatusCancelled) {
				out = append(out, r.id)
			}
		}
		return out
	}
	prune := func(dry bool) (int, admin.Bulk, string) {
		wd.clock.Advance(2 * admin.PruneMargin)
		body := fmt.Sprintf(`{"before":%q,"limit":100,"dryRun":%v}`, wd.clock.Now().Add(-admin.PruneMargin).Format(time.RFC3339Nano), dry)
		rec := do(t, h, "POST", "/runs/prune", body)
		noHidden("prune", rec.Body.String())
		var res struct {
			Pruned, Matched int
		}
		_ = json.Unmarshal(rec.Body.Bytes(), &res)
		return rec.Code, admin.Bulk{Matched: res.Matched, Changed: res.Pruned}, rec.Body.String()
	}
	shown := ended(false)
	if len(shown) == 0 || len(ended(true)) != 0 {
		t.Fatalf("set up: shown ended %v, hidden ended %v", shown, ended(true))
	}
	if code, res, body := prune(true); code != http.StatusOK || res.Matched != len(shown) || res.Changed != 0 {
		t.Errorf("dry prune of shown runs: %d %s, want %d matched", code, body, len(shown))
	}
	if code, res, body := prune(false); code != http.StatusOK || res.Changed != len(shown) {
		t.Errorf("prune of shown runs: %d %s, want %d pruned", code, body, len(shown))
	}
	for _, r := range runs {
		if hiddenIDs[r.id] {
			_ = eng.Cancel(wd.ctx, workflow.RunRef{ID: r.id}) // a failed run cannot be cancelled: it stays unended
		}
	}
	wd.idle()
	hidden := ended(true)
	if len(hidden) == 0 {
		for _, r := range runs {
			if hiddenIDs[r.id] && r.flow == "order" {
				t.Fatalf("the hidden order %s did not end", r.id)
			}
		}
		return // no hidden run could end (by flow: the hidden runs are failed charges)
	}
	for _, dry := range []bool{true, false} {
		if code, _, body := prune(dry); code != http.StatusForbidden {
			t.Errorf("prune (dry %v) with hidden ended runs: %d %s", dry, code, body)
		}
	}
	if got := ended(true); !slices.Equal(got, hidden) {
		t.Errorf("hidden ended runs %v after refused prunes, want %v", got, hidden)
	}
}

// pageIDs is the ids of a page's rows.
func pageIDs(p admin.Page) []workflow.RunID {
	out := make([]workflow.RunID, 0, len(p.Runs))
	for _, r := range p.Runs {
		out = append(out, r.ID)
	}
	return out
}

// checkCursors proves after takes only a cursor this server sealed: a plain
// run id (shown or hidden, real or made up) and a cursor sealed under
// another key or the empty key all get the same 400, so a guessed id tells
// nothing.
func checkCursors(t *testing.T, h http.Handler, runs []visRun) {
	t.Helper()
	bad := do(t, h, "GET", "/runs?limit=1&after=c.nonsense", "")
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("a broken cursor: %d %s", bad.Code, bad.Body)
	}
	afters := []string{"r_00000000000000000000000000000000", "r_ffffffffffffffffffffffffffffffff"}
	for _, r := range runs {
		afters = append(afters, string(r.id), sealWith(t, []byte("not the key, but 32 bytes or more"), string(r.id)), sealWith(t, nil, string(r.id)))
	}
	for _, path := range []string{"/runs", "/failures", "/changed"} {
		for _, after := range afters {
			rec := do(t, h, "GET", path+"?limit=1&after="+url.QueryEscape(after), "")
			if rec.Code != http.StatusBadRequest || rec.Body.String() != bad.Body.String() {
				t.Errorf("%s after %s: %d %s, want %s", path, after, rec.Code, rec.Body, bad.Body)
			}
		}
	}
}
