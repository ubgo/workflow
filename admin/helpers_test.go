package admin_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/internal/workertest"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

type order struct {
	ID string `json:"id"`
}

type receipt struct {
	OK bool `json:"ok"`
}

var approve = workflow.NewSignal[bool]("approve")

// orderV1 reserves, then waits for an approval.
var orderV1 = workflow.Define("order", func(ctx workflow.Ctx, in order) (receipt, error) {
	if _, err := workflow.Run(ctx, "reserve", func(context.Context) (string, error) { return "secret-reservation-" + in.ID, nil }); err != nil {
		return receipt{}, err
	}
	ok, err := workflow.Wait(ctx, "approval", approve)
	if err != nil {
		return receipt{}, err
	}
	return receipt{OK: ok}, nil
}, workflow.Accepts(approve))

// orderEdited is the same version with its first call changed: a run that
// orderV1 started stops as changed under it.
var orderEdited = workflow.Define("order", func(ctx workflow.Ctx, in order) (receipt, error) {
	if err := workflow.Sleep(ctx, "reserve", time.Second); err != nil {
		return receipt{}, err
	}
	ok, err := workflow.Wait(ctx, "approval", approve)
	if err != nil {
		return receipt{}, err
	}
	return receipt{OK: ok}, nil
}, workflow.Accepts(approve))

// failing fails on its only call, for good.
var failing = workflow.Define("charge", func(ctx workflow.Ctx, in order) (receipt, error) {
	_, err := workflow.Run(ctx, "card", func(context.Context) (string, error) {
		return "", workflow.Permanent(errors.New("card declined"))
	})
	return receipt{}, err
})

// world is a memory backend on a fake clock, with a worker that runs a body.
type world struct {
	t     *testing.T
	ctx   context.Context
	clock *clock.Fake
	be    *memory.Backend
	eng   *engine.Engine
	w     *engine.Worker
	stop  func()
	// scheds are added to every worker serve starts.
	scheds []workflow.ScheduleDef
	// watch, when set, is told what the engine shows.
	watch workflow.Observer
}

func newWorld(t *testing.T) *world {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	fake := clock.NewFake(time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC))
	wd := &world{t: t, ctx: ctx, clock: fake, be: memory.New(memory.WithClock(fake))}
	return wd
}

// serve starts an engine and a worker with the bodies; the one before stops.
func (wd *world) serve(defs ...workflow.Definition) *engine.Engine {
	wd.t.Helper()
	if wd.stop != nil {
		wd.stop()
	}
	eng := engine.New(wd.be, engine.Clock(wd.clock), engine.Node("node-a"), engine.Observe(func(o workflow.Observed) {
		if wd.watch != nil {
			wd.watch(o)
		}
	}))
	w := eng.Worker()
	if err := w.Register(defs...); err != nil {
		wd.t.Fatal(err)
	}
	if len(wd.scheds) > 0 {
		if err := w.Schedule(wd.scheds...); err != nil {
			wd.t.Fatal(err)
		}
	}
	wd.eng, wd.w, wd.stop = eng, w, workertest.Start(wd.t, w)
	return eng
}

// idle waits until the worker has run everything due.
func (wd *world) idle() {
	wd.t.Helper()
	if err := wd.w.Idle(wd.ctx); err != nil {
		wd.t.Fatal(err)
	}
}

// changedRun makes a run that stops as changed: orderV1 starts it and parks
// it on its approval; then orderEdited is deployed in its place and the
// approval arrives. It returns the run's id and an Admin over the new engine.
func changedRun(t *testing.T, opts ...admin.Option) (*world, *admin.Admin, workflow.RunID) {
	t.Helper()
	return changedRunIn(t, newWorld(t), opts...)
}

// changedRunIn is changedRun in a world the caller made.
func changedRunIn(t *testing.T, wd *world, opts ...admin.Option) (*world, *admin.Admin, workflow.RunID) {
	t.Helper()
	eng := wd.serve(orderV1)
	h, err := orderV1.Start(wd.ctx, eng, order{ID: "o-1"}, workflow.Labels(map[string]string{"team": "shop"}))
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	id := h.Ref().ID
	wd.serve(orderEdited)
	a := admin.New(wd.eng, opts...)
	if err := a.Send(wd.ctx, id, approve.Name(), []byte("true"), ""); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	row, err := wd.eng.Get(wd.ctx, workflow.RunRef{ID: id})
	if err != nil {
		t.Fatal(err)
	}
	if row.Status != workflow.StatusChanged {
		t.Fatalf("the run is %s, want changed", row.Status)
	}
	return wd, a, id
}

// testCursorKey seals list cursors in tests.
var testCursorKey = []byte("test cursor key, 32 bytes or more")

// newHandler is admin.NewHandler with the test cursor key first (an
// option given here wins); it fails the test when the handler is refused.
func newHandler(t testing.TB, a *admin.Admin, auth admin.Auth[user], opts ...admin.HandlerOption) http.Handler {
	t.Helper()
	h, err := admin.NewHandler(a, auth, append([]admin.HandlerOption{admin.WithCursorKey(testCursorKey)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// looked is the body of a POST to path; for a reset it has the mark of the preview of
// that very reset, as a person sends it.
func looked(t *testing.T, a *admin.Admin, path, body string) string {
	t.Helper()
	id, ok := strings.CutSuffix(strings.TrimPrefix(path, "/runs/"), "/reset")
	if !ok {
		return body
	}
	var req map[string]any
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatal(err)
	}
	run, err := url.PathUnescape(id)
	if err != nil {
		t.Fatal(err)
	}
	p, err := a.PlanReset(t.Context(), workflow.RunID(run), journal.ResetRequest{From: req["from"].(string)})
	if err != nil {
		return body // it has no preview, and is refused for that reason
	}
	req["seen"] = p.Mark
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
