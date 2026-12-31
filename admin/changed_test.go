package admin_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A changed run is listed with its error, and its page names the first
// difference and what to do, with each step's operation.
func TestChangedRun(t *testing.T) {
	wd, a, id := changedRun(t)
	p, err := a.Changed(wd.ctx, backend.RunQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Runs) != 1 || p.Runs[0].ID != id {
		t.Fatalf("changed runs %+v", p.Runs)
	}
	if e := p.Runs[0].Error; e == nil || !strings.Contains(e.Message, "reserve#0") || !strings.Contains(e.Code, "changed") {
		t.Fatalf("the changed run's error %+v", e)
	}
	d, err := a.Run(wd.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if !d.History || len(d.Calls) == 0 || d.Calls[0].Key != "reserve#0" || d.Calls[0].Kind != journal.KindRun {
		t.Fatalf("calls %+v", d.Calls)
	}
	if d.Advice == nil || !strings.Contains(d.Advice.Summary, "no longer makes the calls") {
		t.Fatalf("advice %+v", d.Advice)
	}
	var ops []admin.Operation
	for _, s := range d.Advice.Steps {
		ops = append(ops, s.Op)
	}
	want := []admin.Operation{"", admin.OpResume, admin.OpMove, admin.OpReset, admin.OpCancel}
	if len(ops) != len(want) {
		t.Fatalf("steps %v, want %v", ops, want)
	}
	for i := range want {
		if ops[i] != want[i] {
			t.Fatalf("steps %v, want %v", ops, want)
		}
	}
	// The failures list does not hold it: changed is its own list.
	f, err := a.Failures(wd.ctx, backend.RunQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Runs) != 0 {
		t.Fatalf("failures %+v", f.Runs)
	}
}

// Deploying the old body again and resuming finishes a changed run; the
// advice's first two steps are the way out.
func TestChangedRunResumedOnOldBody(t *testing.T) {
	wd, a, id := changedRun(t)
	wd.serve(orderV1)
	if err := a.Resume(wd.ctx, id); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	d, err := a.Run(wd.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if d.Status != workflow.StatusDone || d.Advice != nil {
		t.Fatalf("status %s advice %+v", d.Status, d.Advice)
	}
}

// The preview refuses what the reset refuses: a run that a worker runs now, a
// cancelled one, and a done one whose key another run has.
func TestPreviewRefusesWhatResetRefuses(t *testing.T) {
	entered, release := make(chan struct{}, 1), make(chan struct{})
	job := workflow.Define("job", func(ctx workflow.Ctx, in order) (receipt, error) {
		return workflow.Run(ctx, "work", func(context.Context) (receipt, error) {
			if in.ID == "blocks" {
				entered <- struct{}{}
				<-release
			}
			return receipt{OK: true}, nil
		})
	})
	wait := workflow.Define("wait", func(ctx workflow.Ctx, in order) (receipt, error) {
		if in.ID == "done" {
			return receipt{}, workflow.Event(ctx, "note", "nothing to wait for")
		}
		ok, err := workflow.Wait(ctx, "approval", approve)
		return receipt{OK: ok}, err
	}, workflow.Accepts(approve))
	wd := newWorld(t)
	eng := wd.serve(job, wait)
	a := admin.New(eng)
	refused := func(name string, id workflow.RunID, want error) {
		t.Helper()
		from := journal.ResetRequest{From: journal.FromStart}
		if name == "a done run" {
			from.From = journal.FromBody
		}
		if _, err := a.PlanReset(wd.ctx, id, from); !errors.Is(err, want) {
			t.Errorf("the preview of %s: %v, want %v", name, err, want)
		}
		if err := a.Reset(wd.ctx, id, from); !errors.Is(err, want) {
			t.Errorf("the reset of %s: %v, want %v", name, err, want)
		}
	}
	start := func(fl workflow.Flow[order, receipt], in string, opts ...workflow.StartOption) workflow.RunID {
		t.Helper()
		h, err := fl.Start(wd.ctx, eng, order{ID: in}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		return h.Ref().ID
	}

	first := start(wait, "done", workflow.Key("k"))
	wd.idle()
	if _, err := a.PlanReset(wd.ctx, first, journal.ResetRequest{From: journal.FromBody}); err != nil {
		t.Errorf("the preview of a done run whose key is free: %v", err)
	}
	second := start(wait, "waits", workflow.Key("k"))
	wd.idle()
	refused("a done run", first, workflow.ErrExists)
	if err := a.Cancel(wd.ctx, second); err != nil {
		t.Fatal(err)
	}
	refused("a cancelled run", second, workflow.ErrRunEnded)

	running := start(job, "blocks")
	select {
	case <-entered:
		refused("a running run", running, journal.ErrLeaseLost)
	case <-wd.ctx.Done():
		t.Error("the job never ran")
	}
	close(release)
	wd.idle()
}

// A reset of a changed run from its start runs it again under the code
// deployed now; the preview lists the call that runs again first.
func TestChangedRunResetFromStart(t *testing.T) {
	wd, a, id := changedRun(t)
	plan, err := a.PlanReset(wd.ctx, id, journal.ResetRequest{From: journal.FromStart})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Again) == 0 || plan.Again[0].Key != "reserve#0" {
		t.Fatalf("plan %+v", plan)
	}
	if err := a.Reset(wd.ctx, id, journal.ResetRequest{From: journal.FromStart}); err != nil {
		t.Fatal(err)
	}
	wd.idle()
	d, err := a.Run(wd.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if d.Attempt != 2 || d.Status == workflow.StatusChanged {
		t.Fatalf("attempt %d status %s", d.Attempt, d.Status)
	}
	if len(d.Attempts) != 1 || d.Attempts[0].Status != workflow.StatusChanged {
		t.Fatalf("attempts %+v", d.Attempts)
	}
}

// A failed run gets the failed advice and is listed under failures.
func TestFailedRun(t *testing.T) {
	wd := newWorld(t)
	eng := wd.serve(failing)
	h, err := failing.Start(wd.ctx, eng, order{ID: "o-2"})
	if err != nil {
		t.Fatal(err)
	}
	wd.idle()
	a := admin.New(eng)
	f, err := a.Failures(wd.ctx, backend.RunQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.Runs) != 1 || f.Runs[0].Error == nil || !strings.Contains(f.Runs[0].Error.Message, "card declined") {
		t.Fatalf("failures %+v", f.Runs)
	}
	d, err := a.Run(wd.ctx, h.Ref().ID)
	if err != nil {
		t.Fatal(err)
	}
	if d.Advice == nil || d.Advice.Steps[0].Op != admin.OpReset || !strings.Contains(d.Advice.Summary, "card#0 failed for good") {
		t.Fatalf("advice %+v", d.Advice)
	}
	if err := a.Cancel(wd.ctx, h.Ref().ID); err != nil {
		t.Fatal(err)
	}
	if err := a.Cancel(wd.ctx, h.Ref().ID); !errors.Is(err, workflow.ErrRunEnded) {
		t.Fatalf("a second cancel: %v", err)
	}
}
