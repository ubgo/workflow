package admin_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
)

// bulkWorld has an ended run first, then two runs waiting on an approval.
func bulkWorld(t *testing.T) (*world, http.Handler, []workflow.RunID) {
	t.Helper()
	wd := newWorld(t)
	eng := wd.serve(orderV1)
	a := admin.New(eng)
	var ids []workflow.RunID
	for _, o := range []string{"o-a", "o-b", "o-c"} {
		h, err := orderV1.Start(wd.ctx, eng, order{ID: o})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, h.Ref().ID)
	}
	wd.idle()
	if err := a.Send(wd.ctx, ids[0], approve.Name(), []byte("true"), ""); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	return wd, newHandler(t, a, (&allowAll{}).auth()), ids
}

func bulkOf(t *testing.T, h http.Handler, path, body string) admin.Bulk {
	t.Helper()
	rec := do(t, h, "POST", path, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("%s %s: %d %s", path, body, rec.Code, rec.Body)
	}
	var b admin.Bulk
	if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
		t.Fatal(err)
	}
	return b
}

// A bulk cancel matches live runs only, so an ended run never takes a place
// in the limit; the dry run counts what the real run cancels.
func TestBulkCancelLiveOnly(t *testing.T) {
	wd, h, ids := bulkWorld(t)
	if b := bulkOf(t, h, "/runs/cancel", `{"flow":"order","limit":1,"dryRun":true}`); b.Matched != 1 || !b.DryRun {
		t.Fatalf("dry run %+v", b)
	}
	if b := bulkOf(t, h, "/runs/cancel", `{"flow":"order","limit":1}`); b.Matched != 1 || b.Changed != 1 || b.Failed != 0 {
		t.Fatalf("cancel %+v", b)
	}
	wd.idle()
	var st []workflow.RunStatus
	for _, id := range ids {
		row, err := wd.eng.Get(wd.ctx, workflow.RunRef{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		st = append(st, row.Status)
	}
	// The ended run stays done; one of the two waiting runs is cancelled.
	if st[0] != workflow.StatusDone || st[1] == st[2] || (st[1] != workflow.StatusCancelled && st[2] != workflow.StatusCancelled) ||
		(st[1] != workflow.StatusWaiting && st[2] != workflow.StatusWaiting) {
		t.Fatalf("statuses %v", st)
	}
	for _, body := range []string{`{"flow":"order","statuses":["done"]}`, `{"statuses":["failed"]}`, `{"statuses":["waiting","cancelled"]}`} {
		if rec := do(t, h, "POST", "/runs/cancel", body); rec.Code != http.StatusBadRequest {
			t.Errorf("cancel %s answered %d", body, rec.Code)
		}
	}
}

// A bulk resume acts on failed and changed runs only, and refuses a filter
// that names any other status.
func TestBulkResumeRefusesOtherStatuses(t *testing.T) {
	_, h, _ := bulkWorld(t)
	for _, body := range []string{`{"statuses":["queued"]}`, `{"statuses":["waiting"]}`, `{"statuses":["changed","done"]}`} {
		if rec := do(t, h, "POST", "/runs/resume", body); rec.Code != http.StatusBadRequest {
			t.Errorf("resume %s answered %d %s", body, rec.Code, rec.Body)
		}
	}
	if b := bulkOf(t, h, "/runs/resume", `{"flow":"order","dryRun":true}`); b.Matched != 0 {
		t.Fatalf("no failed or changed run, matched %+v", b)
	}
	_, a, _ := changedRun(t)
	h2 := newHandler(t, a, (&allowAll{}).auth())
	if b := bulkOf(t, h2, "/runs/resume", `{"statuses":["changed"],"dryRun":true}`); b.Matched != 1 {
		t.Fatalf("changed run, matched %+v", b)
	}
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
	h := newHandler(t, admin.New(eng), (&allowAll{}).auth())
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

// A bulk action reaches every run a filter matches, however many there are: an
// answer that stopped before the last one has next, and the same request with
// it as after goes on from there. The dry run counts the same runs.
func TestBulkGoesOnToTheLastRun(t *testing.T) {
	const n = 2*admin.DefaultLimit + 20
	wd := newWorld(t)
	eng := engine.New(wd.be, engine.Clock(wd.clock))
	var ids []string
	for i := range n {
		run, err := orderV1.Start(wd.ctx, eng, order{ID: fmt.Sprint("o-", i)})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, string(run.Ref().ID))
	}
	h := newHandler(t, admin.New(eng), (&allowAll{}).auth())
	for _, dry := range []bool{true, false} {
		matched, changed, after := 0, 0, ""
		for range 10 {
			body, _ := json.Marshal(map[string]any{"flow": "order", "dryRun": dry, "after": after})
			rec := do(t, h, "POST", "/runs/cancel", string(body))
			var b struct {
				Matched, Changed int
				Next             string
			}
			if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &b) != nil {
				t.Fatalf("%d %s", rec.Code, rec.Body)
			}
			matched, changed, after = matched+b.Matched, changed+b.Changed, b.Next
			if after == "" {
				break
			}
			sealed, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(after, "c."))
			if err != nil {
				t.Fatalf("next %q: %v", after, err)
			}
			for _, id := range ids {
				if strings.Contains(after, id) || strings.Contains(string(sealed), id) {
					t.Fatalf("next %q names run %s", after, id)
				}
			}
		}
		if want := map[bool]int{true: 0, false: n}[dry]; after != "" || matched != n || changed != want {
			t.Errorf("dry run %v: matched %d, changed %d, next %q; want %d and %d", dry, matched, changed, after, n, want)
		}
	}
	if rec := do(t, h, "POST", "/runs/cancel", `{"flow":"order","after":"r_guess"}`); rec.Code != http.StatusBadRequest {
		t.Errorf("an after this server did not make: %d %s", rec.Code, rec.Body)
	}
}
