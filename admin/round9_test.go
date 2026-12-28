package admin_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// endRuns starts n orders and cancels each, step apart on the fake clock,
// and returns their ids.
func endRuns(t *testing.T, wd *world, eng *engine.Engine, prefix string, n int, step time.Duration) []workflow.RunID {
	t.Helper()
	var ids []workflow.RunID
	for i := range n {
		h, err := orderV1.Start(wd.ctx, eng, order{ID: fmt.Sprint(prefix, i)})
		if err != nil {
			t.Fatal(err)
		}
		wd.idle()
		if err := eng.Cancel(wd.ctx, h.Ref()); err != nil {
			t.Fatal(err)
		}
		wd.idle()
		ids = append(ids, h.Ref().ID)
		wd.clock.Advance(step)
	}
	return ids
}

// pruneAt asks for a real or dry prune before at and returns the code, the
// runs pruned and the body.
func pruneAt(t *testing.T, h http.Handler, at time.Time, dry bool) (int, int, string) {
	t.Helper()
	rec := do(t, h, "POST", "/runs/prune", fmt.Sprintf(`{"before":%q,"limit":100,"dryRun":%v}`, at.Format(time.RFC3339Nano), dry))
	var res struct{ Pruned int }
	_ = json.Unmarshal(rec.Body.Bytes(), &res)
	return rec.Code, res.Pruned, rec.Body.String()
}

// openAuth lets every caller do everything.
var openAuth = admin.Auth[user]{
	Identify:  func(*http.Request) (user, error) { return user{}, nil },
	Authorize: func(context.Context, admin.Request[user]) error { return nil },
}

// The checked prune never stops for good: runs that ended after the time do
// not count toward the check bound, however many; when more than the bound
// ended before it, an earlier time prunes them a share at a time; reading
// more rows than the read bound is refused (409) and names no run.
func TestPruneBounds(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	h := newHandler(t, admin.New(eng), openAuth, admin.WithPruneBounds(3, 20))
	early := endRuns(t, wd, eng, "a", 2, time.Minute)
	wd.clock.Advance(time.Hour)
	tB := wd.clock.Now()
	late := endRuns(t, wd, eng, "b", 6, time.Minute)
	wd.clock.Advance(time.Hour)
	left := func() int {
		n := 0
		for _, id := range append(append([]workflow.RunID{}, early...), late...) {
			if _, err := eng.Get(wd.ctx, workflow.RunRef{ID: id}); err == nil {
				n++
			}
		}
		return n
	}

	// 6 runs ended after tB, more than the bound of 3: they do not count.
	if code, pruned, body := pruneAt(t, h, tB, false); code != http.StatusOK || pruned != 2 || left() != 6 {
		t.Fatalf("prune before the late runs: %d %s, %d left", code, body, left())
	}
	// All 6 ended before now: more than 3 is refused, nothing pruned.
	if code, _, body := pruneAt(t, h, wd.clock.Now().Add(-admin.PruneMargin), false); code != http.StatusConflict || !strings.Contains(body, "pick an earlier time") || left() != 6 {
		t.Fatalf("prune over the check bound: %d %s, %d left", code, body, left())
	}
	// An earlier time takes 3, then the rest go.
	if code, pruned, body := pruneAt(t, h, tB.Add(3*time.Minute), false); code != http.StatusOK || pruned != 3 || left() != 3 {
		t.Fatalf("prune of a share: %d %s, %d left", code, body, left())
	}
	if code, pruned, body := pruneAt(t, h, wd.clock.Now().Add(-admin.PruneMargin), false); code != http.StatusOK || pruned != 3 || left() != 0 {
		t.Fatalf("prune of the rest: %d %s, %d left", code, body, left())
	}

	// 21 ended rows to read, over the read bound of 20: refused, naming none.
	tC := wd.clock.Now()
	many := endRuns(t, wd, eng, "c", 21, time.Second)
	wd.clock.Advance(time.Hour)
	for _, dry := range []bool{true, false} {
		code, _, body := pruneAt(t, h, tC, dry)
		if code != http.StatusConflict || !strings.Contains(body, "more than 20 ended runs to read") {
			t.Errorf("prune over the read bound (dry %v): %d %s", dry, code, body)
		}
		for _, id := range many {
			if strings.Contains(body, string(id)) {
				t.Errorf("the refusal names %s", id)
			}
		}
	}
	if code, _, body := pruneAt(t, newHandler(t, admin.New(eng), openAuth), wd.clock.Now().Add(-admin.PruneMargin), false); code != http.StatusOK {
		t.Errorf("default bounds: %d %s", code, body)
	}
}

// noEnd is a memory backend whose rows show no end time for one run.
type noEnd struct {
	*memory.Backend
	id workflow.RunID
}

// Query implements engine.Querier with the run's end time blanked.
func (b noEnd) Query(ctx context.Context, q engine.RunQuery) (engine.RunPage, error) {
	p, err := b.Backend.Query(ctx, q)
	for i := range p.Runs {
		if p.Runs[i].ID == b.id {
			p.Runs[i].Ended = time.Time{}
		}
	}
	return p, err
}

// A done or cancelled run with no end time is never pruned by admin: the
// engine would take it whatever the time, so the prune is refused while
// one exists, before or after the time asked.
func TestPruneNoEndTime(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	ids := endRuns(t, wd, eng, "n", 1, time.Hour)
	h := newHandler(t, admin.New(engine.New(noEnd{wd.be, ids[0]}, engine.Clock(wd.clock))), openAuth)
	for _, at := range []time.Time{wd.clock.Now().Add(-2 * time.Hour), wd.clock.Now().Add(-admin.PruneMargin)} {
		for _, dry := range []bool{true, false} {
			if code, _, body := pruneAt(t, h, at, dry); code != http.StatusConflict || !strings.Contains(body, "no end time") {
				t.Errorf("prune at %s (dry %v): %d %s", at, dry, code, body)
			}
		}
	}
	if _, err := eng.Get(wd.ctx, workflow.RunRef{ID: ids[0]}); err != nil {
		t.Errorf("the run with no end time was pruned: %v", err)
	}
}
