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
	"github.com/ubgo/workflow/memory"
)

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
	if err := json.Unmarshal(do(t, admin.NewHandler(a, (&allowAll{}).auth()), "GET", "/schedules", "").Body.Bytes(), &all); err != nil ||
		len(all.Schedules) != 1 || all.Schedules[0].LastRun == "" {
		t.Fatalf("allowed: %+v %v", all, err)
	}
	last := all.Schedules[0].LastRun
	deny := admin.NewHandler(a, admin.Auth[user]{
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

func (f *failCancels) Cancel(ctx context.Context, id workflow.RunID) error {
	f.mu.Lock()
	f.n++
	n := f.n
	f.mu.Unlock()
	if n > 1 {
		return errors.New("connection refused")
	}
	return f.flaky.Backend.Cancel(ctx, id)
}

// A bulk action stopped by an outage answers the error with the counts of
// the runs it changed before it.
func TestBulkPartialCounts(t *testing.T) {
	wd := newWorld(t)
	fb := &failCancels{flaky: &flaky{Backend: wd.be}}
	eng := engine.New(fb, engine.Clock(wd.clock))
	for _, id := range []string{"b-1", "b-2", "b-3"} {
		if _, err := orderV1.Start(wd.ctx, eng, order{ID: id}); err != nil {
			t.Fatal(err)
		}
	}
	h := admin.NewHandler(admin.New(eng), (&allowAll{}).auth())
	rec := do(t, h, "POST", "/runs/cancel", `{"flow":"order"}`)
	var body struct {
		Error struct{ Code string }
		Bulk  *admin.Bulk
	}
	if rec.Code != http.StatusInternalServerError || json.Unmarshal(rec.Body.Bytes(), &body) != nil || body.Bulk == nil ||
		body.Bulk.Changed != 1 || body.Bulk.Failed != 0 || body.Bulk.Matched != 3 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

// A list's Authorize sees the limit the list applies, not the one asked.
func TestListAuthorizeSeesLimit(t *testing.T) {
	_, a, _ := changedRun(t)
	allow := &allowAll{}
	h := admin.NewHandler(a, allow.auth())
	for path, want := range map[string]int{"/runs?limit=100000": admin.MaxLimit, "/runs": admin.DefaultLimit, "/changed?limit=7": 7} {
		do(t, h, "GET", path, "")
		if q := allow.seen[len(allow.seen)-1].Resource.Query; q == nil || q.Limit != want {
			t.Errorf("%s authorized %+v, want limit %d", path, q, want)
		}
	}
}

// getFails fails the lookup of one run for another reason than not found.
type getFails struct {
	*memory.Backend
	id workflow.RunID
}

func (g *getFails) Get(ctx context.Context, ref workflow.RunRef) (engine.RunRow, error) {
	if ref.ID == g.id {
		return engine.RunRow{}, errors.New("connection refused")
	}
	return g.Backend.Get(ctx, ref)
}

// A run whose lookup fails is treated as one the caller may not see: the
// parent's answers never name the child while the child cannot be read,
// even when Authorize allows everything.
func TestLookupFailureHides(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(pfail, failing)
	if _, err := pfail.Start(wd.ctx, eng, order{ID: "f-2"}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	p, c := onlyRun(t, eng, wd, "pfail"), onlyRun(t, eng, wd, "charge")
	down := engine.New(&getFails{Backend: wd.be, id: c}, engine.Clock(wd.clock))
	h := admin.NewHandler(admin.New(down, admin.WithPayloads(), admin.WithLabels()), admin.Auth[user]{
		Identify:  func(*http.Request) (user, error) { return user{}, nil },
		Authorize: func(context.Context, admin.Request[user]) error { return nil },
	})
	run := "/runs/" + url.PathEscape(string(p))
	if rec := do(t, h, "GET", run, ""); rec.Code != http.StatusOK {
		t.Fatalf("detail %d %s", rec.Code, rec.Body)
	}
	for _, path := range []string{run, "/runs?flow=pfail", "/failures?flow=pfail"} {
		checkHidden(t, h, "GET", path, "", c)
	}
}
