package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// hidesFlow is a handler whose caller may not see runs of the hidden flow.
func hidesFlow(t *testing.T, a *admin.Admin, hidden string, refuse ...admin.Action) http.Handler {
	return newHandler(t, a, admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{Name: "bob"}, nil },
		Authorize: func(_ context.Context, r admin.Request[user]) error {
			if r.Resource.Flow == hidden {
				return errors.New("no")
			}
			for _, x := range refuse {
				if r.Action == x {
					return errors.New("no")
				}
			}
			return nil
		},
	})
}

// The notes of a reset's preview name a hidden child's run id and its calls.
func TestPlanNotesNameHiddenChild(t *testing.T) {
	wd := newWorld(t)
	vault := workflow.Define("vault", func(ctx workflow.Ctx, in order) (receipt, error) {
		_, err := workflow.Run(ctx, "secret-payroll", func(context.Context) (string, error) { return "x", nil })
		return receipt{}, err
	})
	top := workflow.Define("top", func(ctx workflow.Ctx, in order) (receipt, error) {
		if _, err := workflow.Run(ctx, "first", func(context.Context) (string, error) { return "x", nil }); err != nil {
			return receipt{}, err
		}
		return workflow.Call(ctx, "sub", vault, in)
	})
	eng := wd.serve(vault, top)
	h, err := top.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	kids, err := eng.Query(wd.ctx, backend.RunQuery{Flow: "vault"})
	if err != nil || len(kids.Runs) != 1 {
		t.Fatal(kids, err)
	}
	kid := string(kids.Runs[0].ID)
	hd := hidesFlow(t, admin.New(eng), "vault")
	if rec := do(t, hd, "GET", "/runs/"+kid, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("the child is not hidden: %d", rec.Code)
	}
	rec := do(t, hd, "GET", "/runs/"+string(h.Ref().ID)+"/reset-plan?from=~start", "")
	body := rec.Body.String()
	if strings.Contains(body, kid) || strings.Contains(body, "secret-payroll") {
		t.Fatalf("the preview (%d) tells of the hidden child %s:\n%s", rec.Code, kid, body)
	}
	if !strings.Contains(body, `"notesHidden":2`) {
		t.Errorf("the preview does not say that notes are left out:\n%s", body)
	}
	all := do(t, hidesFlow(t, admin.New(eng), "none"), "GET", "/runs/"+string(h.Ref().ID)+"/reset-plan?from=~start", "").Body.String()
	if !strings.Contains(all, "secret-payroll#0 is done") || strings.Contains(all, "notesHidden") {
		t.Errorf("somebody who may see the child reads no note of it:\n%s", all)
	}
}

// Somebody who may not see a child that still runs is told that one does, and not which: the
// reset may have it do a thing twice.
func TestAPlanCountsAHiddenChildThatStillRuns(t *testing.T) {
	wd := newWorld(t)
	vault := workflow.Define("vault", func(ctx workflow.Ctx, in order) (receipt, error) {
		ok, err := workflow.Wait(ctx, "secret-boss", approve)
		return receipt{OK: ok}, err
	}, workflow.Accepts(approve))
	top := workflow.Define("top", func(ctx workflow.Ctx, in order) (receipt, error) { return workflow.Call(ctx, "sub", vault, in) })
	eng := wd.serve(vault, top)
	h, err := top.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	kids, err := eng.Query(wd.ctx, backend.RunQuery{Flow: "vault"})
	if err != nil || len(kids.Runs) != 1 {
		t.Fatal(kids, err)
	}
	kid, path := string(kids.Runs[0].ID), "/runs/"+string(h.Ref().ID)+"/reset-plan?from=~start"
	for hides, sees := range map[string]bool{"vault": false, "none": true} {
		body := do(t, hidesFlow(t, admin.New(eng), hides), "GET", path, "").Body.String()
		if !strings.Contains(body, `"stillRunning":1`) {
			t.Errorf("hides %s: nothing says that a child still runs:\n%s", hides, body)
		}
		if strings.Contains(body, kid) != sees || strings.Contains(body, "may still act") != sees {
			t.Errorf("hides %s: it names the child, want %v:\n%s", hides, sees, body)
		}
	}
}

// A visible child's preview names the calls of a hidden run above it.
func TestPlanEffectsNameHiddenParent(t *testing.T) {
	wd := newWorld(t)
	kid := workflow.Define("kid", func(ctx workflow.Ctx, o order) (receipt, error) {
		if _, err := workflow.Do(ctx, "seat", payCard{}, o); err != nil {
			return receipt{}, err
		}
		seat, _ := workflow.LastCall(ctx)
		if _, err := workflow.Do(workflow.Compensating(ctx, seat), "release", giver{"release", true, nil}, o); err != nil {
			return receipt{}, err
		}
		_, err := workflow.Do(ctx, "tell", giver{"tell", true, workflow.Permanent(errors.New("no mail"))}, o)
		return receipt{}, err
	})
	boss := workflow.Define("boss", func(ctx workflow.Ctx, o order) (receipt, error) {
		return workflow.Call(ctx, "secret-merger", kid, o)
	})
	eng := wd.serve(kid, boss)
	b, err := boss.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	kids, err := eng.Query(wd.ctx, backend.RunQuery{Flow: "kid"})
	if err != nil || len(kids.Runs) != 1 {
		t.Fatal(kids, err)
	}
	hd := hidesFlow(t, admin.New(eng), "boss")
	id := string(kids.Runs[0].ID)
	rec := do(t, hd, "GET", "/runs/"+id+"/reset-plan?from=tell%230", "")
	if s := rec.Body.String(); strings.Contains(s, "secret-merger") || strings.Contains(s, string(b.Ref().ID)) {
		t.Errorf("the preview (%d) names the hidden parent's call:\n%s", rec.Code, s)
	}
	rec = do(t, hd, "GET", "/runs/"+id+"/reset-plan?from=seat%230", "")
	if s := rec.Body.String(); !strings.Contains(s, `"hidden":1`) || strings.Contains(s, "secret-merger") {
		t.Errorf("the refusal counts the parent as hidden and still names its call:\n%s", s)
	}
}

// ActionSend forges the library's own delivery: the end of a child.
func TestSendForgesChildEnd(t *testing.T) {
	wd := newWorld(t)
	approval := workflow.Define("approval", func(ctx workflow.Ctx, in order) (receipt, error) {
		ok, err := workflow.Wait(ctx, "boss", approve)
		return receipt{OK: ok}, err
	}, workflow.Accepts(approve))
	paid := false
	payout := workflow.Define("payout", func(ctx workflow.Ctx, in order) (receipt, error) {
		if _, err := workflow.Run(ctx, "first", func(context.Context) (string, error) { return "x", nil }); err != nil {
			return receipt{}, err
		}
		r, err := workflow.Call(ctx, "approval", approval, in)
		if err != nil {
			return r, err
		}
		_, err = workflow.Run(ctx, "pay", func(context.Context) (string, error) { paid = r.OK; return "", nil })
		return r, err
	})
	eng := wd.serve(approval, payout)
	h, err := payout.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	// The web process of docs/guides/admin.md: an engine with no worker.
	web := engine.New(wd.be, engine.Clock(wd.clock), engine.StartOnly())
	hd := hidesFlow(t, admin.New(web), "approval") // may not even see the approval
	path := "/runs/" + string(h.Ref().ID)
	var p admin.ResetPlan
	if err := json.Unmarshal(do(t, hd, "GET", path+"/reset-plan?from=~start", "").Body.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	inst, _, _ := strings.Cut(p.Again[0].NewKey, "/")
	end, _ := json.Marshal(journal.ChildEnd{Status: "done", Out: []byte(`{"ok":true}`), Codec: "json"})
	body, _ := json.Marshal(map[string]any{"signal": "~end/" + inst + "@a1/approval#0", "value": json.RawMessage(end)})
	rec := do(t, hd, "POST", path+"/send", string(body))
	wd.idle()
	_ = wd.w.Idle(wd.ctx)
	row, err := eng.Get(wd.ctx, workflow.RunRef{ID: h.Ref().ID})
	if err != nil {
		t.Fatal(err)
	}
	if rec.Code == http.StatusOK || paid {
		t.Fatalf("send of %s answered %d %s; the run is %s, output %s, err %v, paid %v, though nobody approved", body, rec.Code, rec.Body, row.Status, row.Output, row.Err, paid)
	}
}

// The summary says what a hidden holder does.
func TestLimitSummaryTellsOfHiddenHolder(t *testing.T) {
	wd := newWorld(t)
	key := func(order) string { return "bank" }
	slow := workflow.Define("slow", func(ctx workflow.Ctx, in order) (receipt, error) {
		ok, err := workflow.Wait(ctx, "approval", approve)
		return receipt{OK: ok}, err
	}, workflow.Accepts(approve))
	hidden := workflow.Define("hidden", func(ctx workflow.Ctx, in order) (receipt, error) {
		return workflow.Call(ctx, "part", slow, in)
	}).LimitBy(1, key)
	mine := workflow.Define("mine", func(ctx workflow.Ctx, in order) (receipt, error) { return receipt{}, nil }).LimitBy(1, key)
	eng := wd.serve(slow, hidden, mine)
	if _, err := hidden.Start(wd.ctx, eng, order{ID: "1"}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	m, err := mine.Start(wd.ctx, eng, order{ID: "2"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	d, _ := readRun(t, hidesFlow(t, admin.New(eng), "hidden"), m.Ref().ID)
	if d.Limit == nil || d.Limit.Hidden != 1 {
		t.Fatalf("%+v", d.Limit)
	}
	if strings.Contains(d.Limit.Summary, "waits for a child") {
		t.Fatalf("the only holder is hidden, and the summary tells its state: %+v", d.Limit)
	}
}

// An engine that has the flow's body refuses the same signal name.
func TestWorkerEngineRefusesReservedSignal(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(parent, orderV1)
	h, err := parent.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	hd := newHandler(t, admin.New(eng), (&allowAll{}).auth())
	rec := do(t, hd, "POST", "/runs/"+string(h.Ref().ID)+"/send", `{"signal":"~end/x@a1/sub#0","value":null}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

// A delivery id in the library's own form makes the real end of a Spawn's group be
// dropped as a duplicate: the run waits for ever. The signal itself is a declared one,
// so an engine with the body lets it through too.
func TestSendDeliveryIDSwallowsGroupEnd(t *testing.T) {
	wd := newWorld(t)
	kid := workflow.Define("kid", func(ctx workflow.Ctx, in order) (receipt, error) {
		ok, err := workflow.Wait(ctx, "approval", approve)
		return receipt{OK: ok}, err
	}, workflow.Accepts(approve))
	top := workflow.Define("top", func(ctx workflow.Ctx, in order) (receipt, error) {
		if _, err := workflow.Run(ctx, "first", func(context.Context) (string, error) { return "x", nil }); err != nil {
			return receipt{}, err
		}
		g, err := workflow.Spawn(ctx, "kids", kid, []order{in})
		if err != nil {
			return receipt{}, err
		}
		_, err = workflow.Wait(ctx, "all", g.Done())
		return receipt{OK: true}, err
	}, workflow.Accepts(approve))
	for _, attack := range []bool{false, true} {
		eng := wd.serve(kid, top)
		h, err := top.Start(wd.ctx, eng, order{ID: "1"})
		if err != nil {
			t.Fatal(err)
		}
		wd.idle()
		hd := newHandler(t, admin.New(eng), (&allowAll{}).auth())
		path := "/runs/" + string(h.Ref().ID)
		var d admin.RunDetail
		if err := json.Unmarshal(do(t, hd, "GET", path, "").Body.Bytes(), &d); err != nil || len(d.Children) != 1 {
			t.Fatal(err, d)
		}
		if attack {
			var p admin.ResetPlan
			if err := json.Unmarshal(do(t, hd, "GET", path+"/reset-plan?from=~start", "").Body.Bytes(), &p); err != nil {
				t.Fatal(err)
			}
			inst, _, _ := strings.Cut(p.Again[0].NewKey, "/")
			rec := do(t, hd, "POST", path+"/send", `{"signal":"approve","value":true,"deliveryId":"`+inst+`@a1/kids#0~done"}`)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("a delivery id of the library's own form: %d %s", rec.Code, rec.Body)
			}
			wd.idle()
		}
		if rec := do(t, hd, "POST", "/runs/"+string(d.Children[0].Run)+"/send", `{"signal":"approve","value":true}`); rec.Code != http.StatusOK {
			t.Fatal(rec.Body)
		}
		wd.idle()
		wd.idle()
		row, err := eng.Get(wd.ctx, h.Ref())
		if err != nil {
			t.Fatal(err)
		}
		if row.Status != workflow.StatusDone {
			t.Fatalf("attack %v: every child is done and the run is %s, waits %+v", attack, row.Status, row.Waits)
		}
	}
}

// The library's own decode error quotes a saved input's value, and the admin
// shows it without WithPayloads.
func TestDecodeErrorShowsPayload(t *testing.T) {
	wd := newWorld(t)
	type oldIn struct {
		Born string `json:"born"`
	}
	type newIn struct {
		Born day `json:"born"`
	}
	wait := func(ctx workflow.Ctx) error { _, err := workflow.Wait(ctx, "ok", approve); return err }
	v1 := workflow.Define("patient", func(ctx workflow.Ctx, in oldIn) (receipt, error) { return receipt{}, wait(ctx) }, workflow.Accepts(approve))
	v2 := workflow.Define("patient", func(ctx workflow.Ctx, in newIn) (receipt, error) { return receipt{}, wait(ctx) }, workflow.Accepts(approve))
	eng := wd.serve(v1)
	h, err := v1.Start(wd.ctx, eng, oldIn{Born: "Jane Roe, 1980"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	wd.serve(v2)
	hd := newHandler(t, admin.New(wd.eng), (&allowAll{}).auth()) // no WithPayloads
	if rec := do(t, hd, "POST", "/runs/"+string(h.Ref().ID)+"/send", `{"signal":"approve","value":true}`); rec.Code != http.StatusOK {
		t.Fatal(rec.Body)
	}
	wd.idle()
	d, raw := readRun(t, hd, h.Ref().ID)
	if strings.Contains(raw, "Jane Roe") {
		t.Fatalf("payloads are hidden, and the run's error shows its input: %+v", d.Error)
	}
}

type day struct{ time.Time }

// A page read tells the instance that the forged names need.
func TestPageTellsReservedSignal(t *testing.T) {
	wd := newWorld(t)
	kid := workflow.Define("kid", func(ctx workflow.Ctx, in order) (receipt, error) {
		ok, err := workflow.Wait(ctx, "approval", approve)
		return receipt{OK: ok}, err
	}, workflow.Accepts(approve))
	top := workflow.Define("top", func(ctx workflow.Ctx, in order) (receipt, error) {
		g, err := workflow.Spawn(ctx, "kids", kid, []order{in})
		if err != nil {
			return receipt{}, err
		}
		res, err := workflow.Wait(ctx, "all", g.Done())
		return receipt{OK: res.Succeeded == 1}, err
	})
	eng := wd.serve(kid, top)
	h, err := top.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	web := engine.New(wd.be, engine.Clock(wd.clock), engine.StartOnly())
	hd := hidesFlow(t, admin.New(web), "kid", admin.ActionPlanReset)
	d, _ := readRun(t, hd, h.Ref().ID)
	sig := strings.TrimPrefix(d.WaitingFor, "signal ")
	body, _ := json.Marshal(map[string]any{"signal": sig, "value": map[string]any{"Succeeded": 1, "Children": []any{}}})
	rec := do(t, hd, "POST", "/runs/"+string(h.Ref().ID)+"/send", string(body))
	wd.idle()
	_ = wd.w.Idle(wd.ctx)
	row, err := eng.Get(wd.ctx, h.Ref())
	if err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusBadRequest || row.Status != workflow.StatusWaiting {
		t.Fatalf("the name %q was read from the run's page and sent back: %d; the run is %s, output %s, err %v", sig, rec.Code, row.Status, row.Output, row.Err)
	}
}

// The hidden run is between the one that is reset and the one that
// gave back, so it is neither Top nor Run nor in an effect of its own.
func TestRefusalNamesHiddenMiddle(t *testing.T) {
	wd := newWorld(t)
	leaf := workflow.Define("leaf", func(ctx workflow.Ctx, o order) (receipt, error) {
		if _, err := workflow.Do(ctx, "seat", payCard{}, o); err != nil {
			return receipt{}, err
		}
		seat, _ := workflow.LastCall(ctx)
		return workflow.Do(workflow.Compensating(ctx, seat), "release", giver{"release", true, nil}, o)
	})
	mid := workflow.Define("mid", func(ctx workflow.Ctx, o order) (receipt, error) { return workflow.Call(ctx, "secret-merger", leaf, o) })
	top := workflow.Define("top", func(ctx workflow.Ctx, o order) (receipt, error) {
		if _, err := workflow.Call(ctx, "sub", mid, o); err != nil {
			return receipt{}, err
		}
		return workflow.Do(ctx, "tell", giver{"tell", true, workflow.Permanent(errors.New("no mail"))}, o)
	})
	eng := wd.serve(leaf, mid, top)
	h, err := top.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	hd := hidesFlow(t, admin.New(eng), "mid")
	path := "/runs/" + string(h.Ref().ID)
	for _, rec := range []string{
		do(t, hd, "GET", path+"/reset-plan?from=~start", "").Body.String(),
		do(t, hd, "POST", path+"/reset", `{"from":"~start"}`).Body.String(),
	} {
		if strings.Contains(rec, "secret-merger") {
			t.Errorf("the refusal names the call of the hidden run in the middle:\n%s", rec)
		}
	}
}

// A parent that is pruned is not in Read, and a note names it.
func TestNoteNamesPrunedParent(t *testing.T) {
	wd := newWorld(t)
	kid := workflow.Define("kid", func(ctx workflow.Ctx, o order) (receipt, error) {
		return workflow.Do(ctx, "tell", giver{"tell", true, workflow.Permanent(errors.New("no mail"))}, o)
	})
	boss := workflow.Define("boss", func(ctx workflow.Ctx, o order) (receipt, error) {
		_, err := workflow.Spawn(ctx, "kids", kid, []order{o}, workflow.Detach())
		return receipt{}, err
	})
	eng := wd.serve(kid, boss)
	b, err := boss.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	id := string(onlyRun(t, eng, wd, "kid"))
	hd := hidesFlow(t, admin.New(eng), "boss")
	wd.clock.Advance(48 * time.Hour)
	n, err := eng.Prune(wd.ctx, wd.clock.Now().Add(-time.Hour), 10)
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
	page := do(t, hd, "GET", "/runs/"+id, "").Body.String()
	if strings.Contains(page, string(b.Ref().ID)) {
		t.Fatal("the page already names it")
	}
	rec := do(t, hd, "GET", "/runs/"+id+"/reset-plan?from=~start", "")
	if rec.Code != http.StatusOK {
		t.Fatal(rec.Body)
	}
	if strings.Contains(rec.Body.String(), string(b.Ref().ID)) {
		t.Fatalf("the preview names the parent whose id the page leaves blank:\n%s", rec.Body)
	}
	if !strings.Contains(rec.Body.String(), "is gone: nobody can say") {
		t.Errorf("the note itself is lost:\n%s", rec.Body)
	}
}
