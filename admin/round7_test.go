package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
)

// visRun is one run of the visibility data set.
type visRun struct {
	id         workflow.RunID
	flow, team string
}

// visWorld starts four runs: a failed charge and a waiting order, each
// for team shop and team ops.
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
	return wd, eng, runs
}

// The class guard for visibility: whatever Authorize scopes by (the run's
// id, its flow, its labels) and whether or not the Admin shows labels, a
// run the caller may not see is never shown, listed, counted, acted on or
// named, by a single read, any list (paged one row at a time), or a bulk
// action, dry or real.
func TestVisibilityClass(t *testing.T) {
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
				h := admin.NewHandler(a, admin.Auth[user]{
					Identify: func(*http.Request) (user, error) { return user{}, nil },
					Authorize: func(_ context.Context, req admin.Request[user]) error {
						if req.Resource.Run != "" && ru.deny(req.Resource, hiddenIDs) {
							return errors.New("not yours")
						}
						return nil
					},
				})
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
				before := map[workflow.RunID]engine.RunRow{}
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
		if pg.Next == "" {
			return got
		}
		after = string(pg.Next)
	}
	t.Fatalf("%s: no end after 50 pages", path)
	return nil
}

// A list stops after MaxScan rows read, short of its page, with a sealed
// cursor that goes on: it never claims the end while runs follow. The
// cursor opens only under the key that sealed it.
func TestListScanBound(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	var ids []workflow.RunID
	for i := range admin.MaxScan + 5 {
		h, err := orderV1.Start(wd.ctx, eng, order{ID: fmt.Sprint("s-", i)})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, h.Ref().ID)
	}
	slices.Sort(ids) // the memory backend lists by id
	shown := ids[len(ids)-1]
	var asked int
	auth := admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			asked++
			if req.Resource.Run != "" && req.Resource.Run != shown {
				return errors.New("not yours")
			}
			return nil
		},
	}
	key := []byte("a test key")
	h := admin.NewHandler(admin.New(eng), auth, admin.WithCursorKey(key))
	var first admin.Page
	rec := do(t, h, "GET", "/runs?limit=10", "")
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &first) != nil || len(first.Runs) != 0 || first.Next == "" {
		t.Fatalf("first page %d %s", rec.Code, rec.Body)
	}
	if asked > admin.MaxScan+1 {
		t.Errorf("one page asked Authorize %d times", asked)
	}
	for _, id := range ids {
		if string(first.Next) == string(id) {
			t.Fatalf("the cursor names a hidden run")
		}
	}
	got := pageAll(t, h, "/runs", 10, func(string, string) {})
	if !slices.Equal(got, []workflow.RunID{shown}) {
		t.Fatalf("paged %v, want %s", got, shown)
	}
	next := url.QueryEscape(string(first.Next))
	same := admin.NewHandler(admin.New(eng), auth, admin.WithCursorKey(key))
	if rec := do(t, same, "GET", "/runs?limit=10&after="+next, ""); rec.Code != http.StatusOK {
		t.Errorf("another handler with the same key: %d %s", rec.Code, rec.Body)
	}
	other := admin.NewHandler(admin.New(eng), auth)
	if rec := do(t, other, "GET", "/runs?limit=10&after="+next, ""); rec.Code != http.StatusBadRequest {
		t.Errorf("another key: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, h, "GET", "/runs?after=c.nonsense", ""); rec.Code != http.StatusBadRequest {
		t.Errorf("a broken cursor: %d %s", rec.Code, rec.Body)
	}
}

// A schedule trigger names the new run only to a caller who may see it.
func TestTriggerHidesRun(t *testing.T) {
	wd := scheduledWorld(t)
	eng := wd.serve(orderV1)
	wd.idle() // the schedule is saved by the worker
	h := admin.NewHandler(admin.New(eng), admin.Auth[user]{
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
