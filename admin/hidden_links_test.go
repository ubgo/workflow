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
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
)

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
	key := []byte("another test key, 32 bytes or more")
	h := newHandler(t, admin.New(eng), auth, admin.WithCursorKey(key))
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
	same := newHandler(t, admin.New(eng), auth, admin.WithCursorKey(key))
	if rec := do(t, same, "GET", "/runs?limit=10&after="+next, ""); rec.Code != http.StatusOK {
		t.Errorf("another handler with the same key: %d %s", rec.Code, rec.Body)
	}
	other := newHandler(t, admin.New(eng), auth)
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
