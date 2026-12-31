package admin_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine/backend"
)

// Queues reads at most QueueScan runs, and says when it stopped there.
func TestQueueScan(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	for i := range 5 {
		if _, err := orderV1.Start(wd.ctx, eng, order{ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	wd.idle()
	for limit, want := range map[int]admin.QueueStats{3: {Scanned: 3, Truncated: true}, 0: {Scanned: 5}} {
		st, err := admin.New(eng, admin.QueueScan(limit)).Queues(wd.ctx)
		if err != nil || st.Scanned != want.Scanned || st.Truncated != want.Truncated || len(st.Queues) != 1 || st.Queues[0].Waiting != want.Scanned {
			t.Errorf("QueueScan(%d): %+v, %v; want %d runs read, stopped %v", limit, st, err, want.Scanned, want.Truncated)
		}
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
