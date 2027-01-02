package admin_test

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/journal"
)

// twoBills asks once for each of two bills, with one signal.
var twoBills = workflow.Define("bills", func(ctx workflow.Ctx, _ order) (receipt, error) {
	for range 2 {
		if _, err := workflow.Wait(ctx, "bill", approve); err != nil {
			return receipt{}, err
		}
	}
	return receipt{OK: true}, nil
}, workflow.Accepts(approve))

// A person answers the question on the page when somebody else has answered it. The answer
// is refused with 409, and the next question, which the person never saw, stays open.
func TestALateAnswerIsRefused(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(twoBills)
	h, err := twoBills.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	a := admin.New(eng)
	hd := newHandler(t, a, (&allowAll{}).auth())
	path := "/runs/" + string(h.Ref().ID)
	page := func() (d admin.RunDetail) {
		t.Helper()
		wd.idle()
		if rec := do(t, hd, "GET", path, ""); rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &d) != nil {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
		return d
	}
	waitsAt := func(d admin.RunDetail, key string) string {
		t.Helper()
		row, err := eng.Get(wd.ctx, h.Ref())
		if err != nil {
			t.Fatal(err)
		}
		want := []admin.SignalWait{{Key: key, Signal: approve.Name(), AnswerID: journal.AnswerID(row.Instance, row.Attempt, key)}}
		if !slices.Equal(d.Waits, want) {
			t.Fatalf("the page says that the run waits for %+v, want %+v", d.Waits, want)
		}
		return d.Waits[0].AnswerID
	}
	answer := func(id string, code int) string {
		t.Helper()
		rec := do(t, hd, "POST", path+"/send", `{"signal":"approve","value":true,"deliveryId":"`+id+`"}`)
		if rec.Code != code {
			t.Fatalf("the answer %s: %d %s, want %d", id, rec.Code, rec.Body, code)
		}
		return rec.Body.String()
	}

	shown := waitsAt(page(), "bill#0")
	if err := a.Send(wd.ctx, h.Ref().ID, approve.Name(), []byte("true"), ""); err != nil { // somebody else
		t.Fatal(err)
	}
	waitsAt(page(), "bill#1")
	if body := answer(shown, http.StatusConflict); !strings.Contains(body, `"code":"conflict"`) || !strings.Contains(body, "look at the run again") {
		t.Errorf("the refusal does not say what to do: %s", body)
	}
	d := page()
	next := waitsAt(d, "bill#1")
	if len(d.Untaken) != 0 {
		t.Fatalf("the refused answer was kept: %v", d.Untaken)
	}
	if later, err := a.RunWith(wd.ctx, h.Ref().ID, admin.CallPage{From: 1}); err != nil || later.Waits != nil {
		t.Errorf("a later page of calls has the waits %+v, %v", later.Waits, err)
	}
	answer(next, http.StatusOK)
	if d := page(); d.Status != workflow.StatusDone || d.Waits != nil {
		t.Fatalf("the run is %s and waits for %+v", d.Status, d.Waits)
	}
}

// What the library itself sends, the end of a child, is no question for an operator: the
// page of the parent gives no id for it.
func TestAWaitForAChildHasNoAnswerID(t *testing.T) {
	wd := newWorld(t)
	group := workflow.Define("group", func(ctx workflow.Ctx, in order) (receipt, error) {
		g, err := workflow.Spawn(ctx, "kids", orderV1, []order{in})
		if err != nil {
			return receipt{}, err
		}
		_, err = workflow.Wait(ctx, "all", g.Done())
		return receipt{OK: true}, err
	})
	eng := wd.serve(parent, group, orderV1)
	for _, fl := range []workflow.Flow[order, receipt]{parent, group} {
		h, err := fl.Start(wd.ctx, eng, order{ID: "1"})
		if err != nil {
			t.Fatal(err)
		}
		wd.idle()
		rec := do(t, newHandler(t, admin.New(eng), (&allowAll{}).auth()), "GET", "/runs/"+string(h.Ref().ID), "")
		if body := rec.Body.String(); !strings.Contains(body, `"status":"waiting"`) || strings.Contains(body, "answerId") {
			t.Errorf("%s: %s", fl.Name(), body)
		}
	}
}

// The page sends the id with an answer to a wait it shows, and none with a signal that
// answers no such wait.
func TestUIAnswersTheWaitItShows(t *testing.T) {
	src := do(t, newHandler(t, admin.New(newWorld(t).serve(twoBills)), (&allowAll{}).auth()), "GET", "/ui/app.js", "").Body.String()
	for _, want := range []string{
		"if (wait) body.deliveryId = wait.answerId;",
		"button('Answer', () => send(w.signal, val, w), { op: 'send' })",
		"send(sig.value, val, waits.find((w) => w.signal === sig.value))",
	} {
		if !strings.Contains(src, want) {
			t.Errorf("app.js lacks %s", want)
		}
	}
}

// A send with no value is refused, since somebody forgot it, and nothing is kept. null is
// a value: a signal that carries nothing has it.
func TestASendNeedsItsValue(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(twoBills)
	h, err := twoBills.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	a := admin.New(eng)
	hd, path := newHandler(t, a, (&allowAll{}).auth()), "/runs/"+string(h.Ref().ID)
	if err := a.Send(wd.ctx, h.Ref().ID, approve.Name(), nil, ""); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a send with no value: %v", err)
	}
	if rec := do(t, hd, "POST", path+"/send", `{"signal":"approve"}`); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "has no value") {
		t.Errorf("a request with no value: %d %s", rec.Code, rec.Body)
	}
	wd.idle()
	var d admin.RunDetail
	if rec := do(t, hd, "GET", path, ""); json.Unmarshal(rec.Body.Bytes(), &d) != nil || len(d.Waits) != 1 || d.Waits[0].Key != "bill#0" {
		t.Errorf("the run took a value that nobody gave: %+v", d.Waits)
	}
	if rec := do(t, hd, "POST", path+"/send", `{"signal":"approve","value":null}`); rec.Code != http.StatusOK {
		t.Errorf("a signal that carries nothing: %d %s", rec.Code, rec.Body)
	}
}
