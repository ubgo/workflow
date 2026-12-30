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
	"github.com/ubgo/workflow/engine/backend"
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

// The checked prune never stops for good: runs that ended after the time are
// not read (EndedBefore) and do not count toward the bound, however many;
// when more than the bound ended before it, an earlier time prunes them a
// share at a time.
func TestPruneBounds(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	h := newHandler(t, admin.New(eng), openAuth, admin.WithPruneBound(3))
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

	// 25 runs ended after tC, many times the bound: a prune before tC reads
	// none of them and finishes.
	tC := wd.clock.Now()
	endRuns(t, wd, eng, "c", 25, time.Second)
	wd.clock.Advance(time.Hour)
	for _, dry := range []bool{true, false} {
		if code, pruned, body := pruneAt(t, h, tC, dry); code != http.StatusOK || pruned != 0 || !strings.Contains(body, `"matched":0`) {
			t.Errorf("prune before 25 later runs (dry %v): %d %s", dry, code, body)
		}
	}
	if code, pruned, body := pruneAt(t, newHandler(t, admin.New(eng), openAuth), wd.clock.Now().Add(-admin.PruneMargin), false); code != http.StatusOK || pruned != 25 {
		t.Errorf("default bound: %d %s", code, body)
	}
}

// noEnd is a memory backend whose query breaks the EndedBefore contract for
// one run: its row comes back with no end time.
type noEnd struct {
	*memory.Backend
	id workflow.RunID
}

// Query implements backend.Querier with the run's end time blanked.
func (b noEnd) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	p, err := b.Backend.Query(ctx, q)
	for i := range p.Runs {
		if p.Runs[i].ID == b.id {
			p.Runs[i].Ended = time.Time{}
		}
	}
	return p, err
}

// A backend whose query returns a row outside EndedBefore (here a run with
// no end time) makes the checked prune fail closed: nothing is pruned, and
// the answer is a bare internal error that names no run.
func TestPruneBackendContract(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	ids := endRuns(t, wd, eng, "n", 1, 2*time.Hour)
	h := newHandler(t, admin.New(engine.New(noEnd{wd.be, ids[0]}, engine.Clock(wd.clock))), openAuth)
	for _, at := range []time.Time{wd.clock.Now().Add(-time.Hour), wd.clock.Now().Add(-admin.PruneMargin)} {
		for _, dry := range []bool{true, false} {
			if code, _, body := pruneAt(t, h, at, dry); code != http.StatusInternalServerError || strings.Contains(body, string(ids[0])) {
				t.Errorf("prune at %s (dry %v): %d %s", at, dry, code, body)
			}
		}
	}
	if _, err := eng.Get(wd.ctx, workflow.RunRef{ID: ids[0]}); err != nil {
		t.Errorf("the run with no end time was pruned: %v", err)
	}
}

// The default queue is paused by name over HTTP ({"default":true}, the
// engine's PauseTarget{}): its runs wait, the pause is listed and the
// queue shows paused; an empty body, or one naming two targets, pauses
// nothing.
func TestPauseDefaultQueue(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	h := newHandler(t, admin.New(eng), openAuth)
	for _, body := range []string{`{}`, `{"queue":"mail","flow":"order"}`, `{"default":true,"queue":"mail"}`, `{"default":false}`} {
		if rec := do(t, h, "POST", "/pause", body); rec.Code != http.StatusBadRequest {
			t.Errorf("pause %s: %d %s", body, rec.Code, rec.Body)
		}
	}
	if ps, _ := eng.Paused(wd.ctx); len(ps) != 0 {
		t.Fatalf("refused bodies paused %v", ps)
	}
	if rec := do(t, h, "POST", "/pause", `{"default":true}`); rec.Code != http.StatusOK {
		t.Fatalf("pause the default queue: %d %s", rec.Code, rec.Body)
	}
	if ps, _ := eng.Paused(wd.ctx); len(ps) != 1 || ps[0] != (backend.PauseTarget{}) {
		t.Fatalf("paused %v, want the default queue", ps)
	}
	run, err := orderV1.Start(wd.ctx, eng, order{ID: "held"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	if row, _ := eng.Get(wd.ctx, run.Ref()); row.Status != workflow.StatusQueued {
		t.Errorf("a run on the paused default queue is %s, want queued", row.Status)
	}
	if body := do(t, h, "GET", "/pauses", "").Body.String(); !strings.Contains(body, `{"default":true}`) {
		t.Errorf("pauses: %s", body)
	}
	var st admin.QueueStats
	rec := do(t, h, "GET", "/queues", "")
	if json.Unmarshal(rec.Body.Bytes(), &st) != nil || len(st.Queues) != 1 || st.Queues[0].Name != "" || !st.Queues[0].Paused {
		t.Errorf("queues: %s", rec.Body)
	}
	if rec := do(t, h, "POST", "/resume", `{"default":true}`); rec.Code != http.StatusOK {
		t.Fatalf("resume the default queue: %d %s", rec.Code, rec.Body)
	}
	wd.idle()
	if row, _ := eng.Get(wd.ctx, run.Ref()); row.Status == workflow.StatusQueued {
		t.Errorf("the run still waits after the resume")
	}
}

// A bad pause body reaches Authorize with no target, never with
// PauseTarget{}, which would name the default queue to Authorize and the
// audit; a good body names its target.
func TestPauseBadBodyNoTarget(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	var a allowAll
	h := newHandler(t, admin.New(eng), a.auth())
	for _, body := range []string{`{}`, `{"queue":"mail","flow":"order"}`, `{"default":false}`} {
		if rec := do(t, h, "POST", "/pause", body); rec.Code != http.StatusBadRequest {
			t.Errorf("pause %s: %d", body, rec.Code)
		}
	}
	if rec := do(t, h, "POST", "/pause", `{"queue":"mail"}`); rec.Code != http.StatusOK {
		t.Fatalf("pause mail: %d %s", rec.Code, rec.Body)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	var got []string
	for _, req := range a.seen {
		if req.Action != admin.ActionPause {
			continue
		}
		if req.Resource.Pause == nil {
			got = append(got, "nil")
		} else {
			got = append(got, fmt.Sprintf("%+v", *req.Resource.Pause))
		}
	}
	if len(got) != 4 || got[0] != "nil" || got[1] != "nil" || got[2] != "nil" || got[3] == "nil" {
		t.Errorf("Authorize saw targets %v, want nil for the three bad bodies and mail last", got)
	}
}
