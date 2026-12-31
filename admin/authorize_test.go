package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
)

// change is a request that changes something in the world of changesIn.
type change struct {
	route
	// bodyFirst: the body names what the action is about, so it is read before
	// Authorize is asked.
	bodyFirst bool
}

// changesIn makes a world where each of the changes it returns has something
// to act on, and state, which reads all that they could change. changed is the
// run that the changes about one run name.
func changesIn(t *testing.T) (a *admin.Admin, changed workflow.RunID, changes []change, state func() string) {
	t.Helper()
	wd := newWorld(t)
	for _, name := range []string{"nightly", "paused"} {
		wd.scheds = append(wd.scheds, workflow.Schedule(orderV1, name, cron.Spec{Expr: "0 3 * * *"}, order{ID: name}))
	}
	_, a, changed = changedRunIn(t, wd)
	ctx := wd.ctx
	for _, id := range []string{"ended", "live"} {
		run, err := orderEdited.Start(ctx, wd.eng, order{ID: id})
		if err != nil {
			t.Fatal(err)
		}
		wd.idle()
		if id == "ended" {
			if err := a.Cancel(ctx, run.Ref().ID); err != nil {
				t.Fatal(err)
			}
			wd.idle()
		}
	}
	err := errors.Join(wd.eng.PauseSchedule(ctx, "order", "paused"), a.Pause(ctx, backend.PauseTarget{Queue: "held"}))
	if err != nil {
		t.Fatal(err)
	}
	wd.clock.Advance(time.Hour)
	wd.idle()
	before, err := json.Marshal(wd.clock.Now().Add(-30 * time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	run := "/runs/" + string(changed)
	changes = []change{
		{route{"POST", run + "/reset", `{"from":"~start"}`, admin.ActionResetRun}, true},
		{route{"POST", run + "/cancel", `{}`, admin.ActionCancelRun}, false},
		{route{"POST", run + "/resume", `{}`, admin.ActionResumeRun}, false},
		{route{"POST", run + "/move", `{"version":1}`, admin.ActionMoveRun}, true},
		{route{"POST", run + "/send", `{"signal":"approve","value":true}`, admin.ActionSend}, true},
		{route{"POST", "/runs/cancel", `{"flow":"order"}`, admin.ActionCancelRuns}, true},
		{route{"POST", "/runs/resume", `{"flow":"order"}`, admin.ActionResumeRuns}, true},
		{route{"POST", "/runs/prune", `{"before":` + string(before) + `,"limit":10}`, admin.ActionPruneRuns}, true},
		{route{"POST", "/pause", `{"queue":"mail"}`, admin.ActionPause}, true},
		{route{"POST", "/resume", `{"queue":"held"}`, admin.ActionUnpause}, true},
		{route{"POST", "/schedules/order/nightly/pause", `{}`, admin.ActionPauseSchedule}, false},
		{route{"POST", "/schedules/order/paused/resume", `{}`, admin.ActionResumeSchedule}, false},
		{route{"POST", "/schedules/order/nightly/trigger", `{}`, admin.ActionTriggerSchedule}, false},
		{route{"DELETE", "/schedules/order/nightly", ``, admin.ActionDeleteSchedule}, false},
		{route{"POST", "/flows/order/version", `{"mode":"set","version":1}`, admin.ActionSetFlowVersion}, true},
	}
	state = func() string {
		t.Helper()
		run, err1 := a.Run(ctx, changed)
		runs, err2 := a.Runs(ctx, engineQuery())
		schedules, err3 := a.Schedules(ctx)
		paused, err4 := a.Paused(ctx)
		version, err5 := a.FlowVersions(ctx, "order")
		version.Nodes = nil // a worker writes there by itself
		b, err6 := json.Marshal([]any{run, runs, schedules, paused, version})
		if err := errors.Join(err1, err2, err3, err4, err5, err6); err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	return a, changed, changes, state
}

// bodyRead tells whether anybody read a request's body.
type bodyRead struct {
	io.Reader
	read bool
}

func (b *bodyRead) Read(p []byte) (int, error) {
	b.read = true
	return b.Reader.Read(p)
}

// ask sends r to h with this body, and tells whether the body was read.
func ask(h http.Handler, r route, body string) (*httptest.ResponseRecorder, bool) {
	b := &bodyRead{Reader: strings.NewReader(body)}
	req := httptest.NewRequest(r.method, r.path, b)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec, b.read
}

// Every route asks Authorize for its own action before it acts, and before it
// reads the body, unless the body names what the action is about. A caller who
// may see the runs and do nothing gets 403 on each, and nothing changes.
func TestAuthorizeComesBeforeTheAct(t *testing.T) {
	a, id, changes, state := changesIn(t)
	var last admin.Action
	h := newHandler(t, a, admin.Auth[user]{
		Identify: func(*http.Request) (user, error) { return user{Name: "eve"}, nil },
		Authorize: func(_ context.Context, req admin.Request[user]) error {
			if last = req.Action; last == admin.ActionShowRun {
				return nil
			}
			return errors.New("no")
		},
	})
	was, tried := state(), map[admin.Action]bool{}
	for _, c := range changes {
		tried[c.action] = true
		rec, read := ask(h, c.route, c.body)
		if rec.Code != http.StatusForbidden || errCode(t, rec) != admin.CodeForbidden || last != c.action {
			t.Errorf("%s %s: %d %s, asked last for %s", c.method, c.path, rec.Code, rec.Body, last)
		}
		if read != c.bodyFirst {
			t.Errorf("%s %s: the body was read before Authorize: %v, want %v", c.method, c.path, read, c.bodyFirst)
		}
		if now := state(); now != was {
			t.Fatalf("%s %s was refused and changed something:\n%s\n%s", c.method, c.path, was, now)
		}
	}
	for _, act := range admin.Actions {
		if !act.ReadOnly() && !tried[act] {
			t.Errorf("no change here for %s", act)
		}
	}
	for _, r := range routesFor(id) {
		if !r.action.ReadOnly() || r.action == admin.ActionShowRun {
			continue
		}
		rec, read := ask(h, r, "{}")
		if rec.Code != http.StatusForbidden || last != r.action || read {
			t.Errorf("%s %s: %d %s, asked last for %s, body read %v", r.method, r.path, rec.Code, rec.Body, last, read)
		}
	}
}

// A body that is not the route's is refused before the act, on every route
// that takes one. Where the body names what the action is about, Authorize is
// not asked; elsewhere it was asked before.
func TestBodyIsReadBeforeTheAct(t *testing.T) {
	a, _, changes, state := changesIn(t)
	allow := &allowAll{}
	h := newHandler(t, a, allow.auth())
	was := state()
	for _, c := range changes {
		if c.method != http.MethodPost {
			continue
		}
		allow.seen = nil
		if rec, _ := ask(h, c.route, `{"nope":1}`); rec.Code != http.StatusBadRequest || errCode(t, rec) != admin.CodeInvalid {
			t.Errorf("%s %s: %d %s", c.method, c.path, rec.Code, rec.Body)
		}
		asked := false
		for _, req := range allow.seen {
			asked = asked || req.Action == c.action
		}
		if asked == c.bodyFirst || c.bodyFirst && len(allow.seen) > 0 {
			t.Errorf("%s %s asked %+v before the body was read", c.method, c.path, allow.seen)
		}
		if now := state(); now != was {
			t.Fatalf("%s %s was refused and changed something:\n%s\n%s", c.method, c.path, was, now)
		}
	}
}
