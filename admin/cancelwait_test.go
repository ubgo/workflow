package admin_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
)

// deaf starts n calls at once that do not listen to their ctx: each returns
// when free is closed. A finished call comes before them, and a child that
// waits for an approval runs beside them.
func deaf(n int, running chan<- string, free <-chan struct{}) workflow.Flow[order, receipt] {
	return workflow.Define("deaf", func(ctx workflow.Ctx, in order) (receipt, error) {
		if _, err := workflow.Run(ctx, "reserve", func(context.Context) (bool, error) { return true, nil }); err != nil {
			return receipt{}, err
		}
		var calls []*workflow.Future[bool]
		for i := range n {
			calls = append(calls, workflow.Go(ctx, func(ctx workflow.Ctx) (bool, error) {
				return workflow.Run(ctx, fmt.Sprintf("slow-%02d", i), func(context.Context) (bool, error) {
					running <- "slow"
					<-free
					return true, nil
				})
			}))
		}
		if _, err := workflow.Call(ctx, "part", parcel, in); err != nil {
			return receipt{}, err
		}
		for _, c := range calls {
			if _, err := c.Get(ctx); err != nil {
				return receipt{}, err
			}
		}
		return receipt{}, nil
	})
}

// startDeaf serves deaf with n calls and returns once all of them run.
func startDeaf(t *testing.T, wd *world, n int) (run workflow.Handle[receipt], free func()) {
	t.Helper()
	running, gate := make(chan string, n), make(chan struct{})
	freed := false
	free = func() {
		if !freed {
			freed = true
			close(gate)
		}
	}
	fl := deaf(n, running, gate)
	eng := wd.serve(fl, parcel)
	t.Cleanup(free) // before the worker drains
	run, err := fl.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	for range n {
		select {
		case <-running:
		case <-wd.ctx.Done():
			t.Fatal("the calls did not start")
		}
	}
	return run, free
}

// The page of a run that was asked to cancel names the call it waits for: the
// one in flight, not the finished call and not the child, whichever page of
// the calls is shown.
func TestCancelWaitNamesTheRunningCall(t *testing.T) {
	wd := newWorld(t)
	run, free := startDeaf(t, wd, 1)
	h := newHandler(t, admin.New(wd.eng), (&allowAll{}).auth())
	id := run.Ref().ID
	if d, _ := readRun(t, h, id); d.CancelWait != nil {
		t.Fatalf("nobody asked for a cancel: %+v", d.CancelWait)
	}
	if err := run.Cancel(wd.ctx); err != nil {
		t.Fatal(err)
	}
	for _, page := range []string{"", "?calls_limit=1"} {
		var d admin.RunDetail
		raw := do(t, h, "GET", "/runs/"+string(id)+page, "").Body.Bytes()
		if err := json.Unmarshal(raw, &d); err != nil {
			t.Fatal(err, string(raw))
		}
		w := d.CancelWait
		if !d.CancelAsked || w == nil || !slices.Equal(w.Calls, []string{"slow-00#0"}) || w.Running != 1 ||
			!strings.HasPrefix(w.Summary, "The run ends when slow-00#0 has returned.") || !strings.Contains(w.Summary, "stopping the worker (node-a)") {
			t.Fatalf("page %q: asked %v, %+v", page, d.CancelAsked, w)
		}
	}
	free()
	if _, err := run.Result(wd.ctx); err == nil {
		t.Fatal("the run was not cancelled")
	}
	if d, _ := readRun(t, h, id); d.Status != workflow.StatusCancelled || d.CancelWait != nil {
		t.Fatalf("after the end: %s %+v", d.Status, d.CancelWait)
	}
}

// Of many running calls the first are named and the rest are counted.
func TestCancelWaitCountsManyCalls(t *testing.T) {
	wd := newWorld(t)
	run, _ := startDeaf(t, wd, admin.MaxCancelCalls+2)
	if err := run.Cancel(wd.ctx); err != nil {
		t.Fatal(err)
	}
	d, err := admin.New(wd.eng).Run(wd.ctx, run.Ref().ID)
	if err != nil {
		t.Fatal(err)
	}
	if w := d.CancelWait; w == nil || len(w.Calls) != admin.MaxCancelCalls || w.Running != admin.MaxCancelCalls+2 || !strings.Contains(w.Summary, " and 2 more have returned.") {
		t.Fatalf("%+v", w)
	}
}

// Once the worker of a cancelled run is dead, its lease over, the page no
// longer says that its call or its worker ends the run: any worker does.
func TestCancelWaitOfADeadWorker(t *testing.T) {
	wd := newWorld(t)
	web := engine.New(wd.be, engine.Clock(wd.clock), engine.Node("web"), engine.StartOnly())
	run, err := workflow.Define("deaf", func(workflow.Ctx, order) (receipt, error) { return receipt{}, nil }).Start(wd.ctx, web, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	claimed, _, err := wd.be.Claim(wd.ctx, backend.ClaimRequest{Node: "node-a", Max: 1, Lease: time.Minute, LiveWithin: time.Minute, Holds: []string{"codec:json"},
		Flows: map[string]backend.ServedFlow{"deaf": {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(claimed) != 1 {
		t.Fatal(claimed, err)
	}
	if err := run.Cancel(wd.ctx); err != nil {
		t.Fatal(err)
	}
	summary := func() string {
		t.Helper()
		d, err := admin.New(web).Run(wd.ctx, run.Ref().ID)
		if err != nil || d.CancelWait == nil {
			t.Fatal(d.CancelWait, err)
		}
		return d.CancelWait.Summary
	}
	if got := summary(); !strings.HasPrefix(got, "No call is running.") {
		t.Fatalf("while its lease holds: %s", got)
	}
	wd.clock.Advance(time.Minute)
	if got, want := summary(), "Its worker (node-a) no longer answers. The run ends as soon as any worker runs."; got != want {
		t.Fatalf("after its lease: %s", got)
	}
	wd.serve(workflow.Define("deaf", func(workflow.Ctx, order) (receipt, error) { return receipt{}, nil }))
	if err := wd.eng.Idle(wd.ctx); err != nil {
		t.Fatal(err)
	}
	if row, err := wd.eng.Get(wd.ctx, run.Ref()); err != nil || row.Status != workflow.StatusCancelled {
		t.Fatalf("the next worker did not end it: %s %v", row.Status, err)
	}
}

// With no call in flight, or on a backend that cannot show the calls, the page
// says so instead of naming one.
func TestCancelWaitWithoutACall(t *testing.T) {
	wd := newWorld(t)
	inBody, gate := make(chan struct{}), make(chan struct{})
	fl := workflow.Define("thinks", func(ctx workflow.Ctx, in order) (receipt, error) {
		close(inBody)
		<-gate
		return receipt{}, nil
	})
	eng := wd.serve(fl)
	t.Cleanup(func() { close(gate) })
	run, err := fl.Start(wd.ctx, eng, order{ID: "1"})
	if err != nil {
		t.Fatal(err)
	}
	<-inBody
	if err := run.Cancel(wd.ctx); err != nil {
		t.Fatal(err)
	}
	for want, e := range map[string]*engine.Engine{
		"No call is running.":                       eng,
		"This backend cannot show which calls run.": engineOver(wd, bare{wd.be}),
	} {
		d, err := admin.New(e).Run(wd.ctx, run.Ref().ID)
		if err != nil {
			t.Fatal(err)
		}
		if w := d.CancelWait; w == nil || len(w.Calls) != 0 || !strings.Contains(w.Summary, want) {
			t.Errorf("want %q: %+v", want, w)
		}
	}
}

// The page shows what the answer says of a cancel.
func TestUIShowsTheCancelWait(t *testing.T) {
	src := do(t, newHandler(t, admin.New(newWorld(t).serve(parcel)), (&allowAll{}).auth()), "GET", "/ui/app.js", "").Body.String()
	for _, want := range []string{
		"if (r.cancelWait) out.push(cancelBox(r.cancelWait));",
		"el('div', { class: 'title' }, 'Asked to cancel'), el('div', {}, w.summary)",
	} {
		if !strings.Contains(src, want) {
			t.Errorf("app.js lacks %s", want)
		}
	}
}
