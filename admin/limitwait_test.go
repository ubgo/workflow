package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine/backend"
)

func sellerKey(order) string { return "seller:7" }

// parcel waits for an approval and holds its seller's limit meanwhile.
var parcel = workflow.Define("parcel", func(ctx workflow.Ctx, in order) (receipt, error) {
	ok, err := workflow.Wait(ctx, "approval", approve)
	return receipt{OK: ok}, err
}, workflow.Accepts(approve)).LimitBy(1, sellerKey)

// bundle calls a parcel of the same seller under the same limit.
var bundle = workflow.Define("bundle", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Call(ctx, "part", parcel, in)
}).LimitBy(1, sellerKey)

func readRun(t *testing.T, h http.Handler, id workflow.RunID) (admin.RunDetail, string) {
	t.Helper()
	rec := do(t, h, "GET", "/runs/"+string(id), "")
	var d admin.RunDetail
	if err := json.Unmarshal(rec.Body.Bytes(), &d); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("%d %v %s", rec.Code, err, rec.Body)
	}
	return d, rec.Body.String()
}

// The run page says which full limit a run waits for, who holds it, and how
// the wait can end (design 6.8).
func TestLimitWaitShown(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(parcel, bundle)
	a := admin.New(eng)
	h := newHandler(t, a, (&allowAll{}).auth())
	first, err := parcel.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	second, err := parcel.Start(wd.ctx, eng, order{ID: "2"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	if d, _ := readRun(t, h, first.Ref().ID); d.Limit != nil || d.WaitingFor != "signal approve" {
		t.Fatalf("the holder: %+v, waits for %q", d.Limit, d.WaitingFor)
	}
	d, _ := readRun(t, h, second.Ref().ID)
	w := d.Limit
	if d.WaitingFor != "a slot of limit seller:7" || w == nil || w.Key != "seller:7" || w.Max != 1 || w.Held != 1 || w.Hidden != 0 || w.Forever ||
		len(w.Holders) != 1 || w.Holders[0] != (admin.LimitHolder{Run: first.Ref().ID, Flow: "parcel", Status: workflow.StatusWaiting}) ||
		w.Summary != "Slots held: 1 of 1. The run goes on when a slot is free." {
		t.Fatalf("waits for %q, %+v", d.WaitingFor, w)
	}
	var p admin.Page
	if err := json.Unmarshal(do(t, h, "GET", "/runs?status=queued", "").Body.Bytes(), &p); err != nil || len(p.Runs) != 1 || p.Runs[0].WaitingFor != d.WaitingFor {
		t.Fatalf("the list: %v %+v", err, p.Runs)
	}
	if err := eng.SetLimit(wd.ctx, "seller:7", backend.MaxRuns(0)); err != nil {
		t.Fatal(err)
	}
	if err := first.Cancel(wd.ctx); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	if d, _ = readRun(t, h, second.Ref().ID); d.Limit == nil || d.Limit.Held != 0 || d.Limit.Forever || !strings.Contains(d.Limit.Summary, "until somebody raises it") {
		t.Fatalf("a limit of 0: %+v", d.Limit)
	}
	if err := eng.SetLimit(wd.ctx, "seller:7", backend.MaxRuns(1)); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	if d, _ = readRun(t, h, second.Ref().ID); d.Limit != nil {
		t.Fatalf("it holds its slot and still waits for one: %+v", d.Limit)
	}
}

// A holder the caller may not see is only counted: not its id, not its flow.
// A wait for a run's own parent is said to last for ever all the same.
func TestLimitWaitHidesHolders(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(parcel, bundle)
	b, err := bundle.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	kids, err := eng.Query(wd.ctx, backend.RunQuery{Flow: "parcel"})
	if err != nil || len(kids.Runs) != 1 {
		t.Fatal(kids, err)
	}
	for _, may := range []bool{true, false} {
		h := newHandler(t, admin.New(eng), admin.Auth[user]{
			Identify: func(*http.Request) (user, error) { return user{Name: "ops"}, nil },
			Authorize: func(_ context.Context, req admin.Request[user]) error {
				if !may && req.Resource.Flow == "bundle" {
					return errors.New("no")
				}
				return nil
			},
		})
		d, raw := readRun(t, h, kids.Runs[0].ID)
		w := d.Limit
		if w == nil || !w.Forever || w.Held != 1 || !strings.Contains(w.Summary, "does not end by itself") {
			t.Fatalf("%+v", w)
		}
		if shown := strings.Contains(raw, string(b.Ref().ID)) || strings.Contains(raw, `"bundle"`); shown != may {
			t.Fatalf("may see the holder %v, shown %v: %s", may, shown, raw)
		}
		if may && (len(w.Holders) != 1 || !w.Holders[0].Above || !strings.Contains(w.Holders[0].Child, "/part") || w.Hidden != 0) || !may && (len(w.Holders) != 0 || w.Hidden != 1) {
			t.Fatalf("may see it %v: %+v", may, w)
		}
	}
}
