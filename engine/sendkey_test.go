package engine_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// Maria is asked to approve build 1 of the api. Somebody cancels it, and build
// 2 starts under the same key. Her late yes, sent by the key, must not approve
// build 2, which she never saw.
func TestALateYesDoesNotApproveTheNextBuild(t *testing.T) {
	approve := workflow.NewSignal[string]("approve")
	deploy := workflow.Define("deploy", func(ctx workflow.Ctx, build string) (string, error) {
		who, err := workflow.Wait(ctx, "approve", approve)
		return build + " approved by " + who, err
	}, workflow.Accepts(approve))
	r := newRig(t)
	r.worker(r.eng, defs(deploy))
	start := func(build string, opts ...workflow.StartOption) workflow.Handle[string] {
		t.Helper()
		h, err := deploy.Start(r.ctx, r.eng, build, opts...)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
	yes := func(to workflow.RunRef) error { return workflow.Send(r.ctx, r.eng, to, approve, "maria") }

	one := start("build 1", workflow.Key("api"))
	if err := one.Cancel(r.ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := one.Result(r.ctx); !errors.Is(err, workflow.ErrCancelled) {
		t.Fatal(err)
	}
	two := start("build 2", workflow.Key("api"))

	err := yes(deploy.Key("api"))
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "the run's id") || !strings.Contains(err.Error(), "KeepKey") {
		t.Errorf("a yes by a key that is not kept: %v", err)
	}
	if err := yes(one.Ref()); !errors.Is(err, workflow.ErrRunEnded) {
		t.Errorf("a yes to build 1: %v", err)
	}
	r.idle(r.eng)
	if info, err := two.Info(r.ctx); err != nil || info.Status != workflow.StatusWaiting || info.Kept != 0 {
		t.Errorf("build 2 did not stay waiting with nothing sent: %+v, %v", info, err)
	}
	if err := yes(two.Ref()); err != nil {
		t.Fatal(err)
	}
	if out, err := two.Result(r.ctx); out != "build 2 approved by maria" || err != nil {
		t.Error(out, err)
	}

	kept := start("build 3", workflow.Key("web"), workflow.KeepKey())
	if err := yes(deploy.Key("web")); err != nil {
		t.Fatal(err)
	}
	if out, err := kept.Result(r.ctx); out != "build 3 approved by maria" || err != nil {
		t.Error(out, err)
	}
	if err := yes(deploy.Key("web")); !errors.Is(err, workflow.ErrRunEnded) {
		t.Errorf("a yes by a kept key after the end: %v", err)
	}
}

// One rule for every operation that acts on a run or waits for it. A look by
// key is allowed and names the run it found.
func TestAnUnkeptKeyNamesNoRunToActOn(t *testing.T) {
	never := workflow.NewSignal[int]("never")
	fl := workflow.Define("stays", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Wait(ctx, "w", never) }, workflow.Accepts(never))
	r := newRig(t)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, 1, workflow.Key("k"))
	if err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	key := fl.Key("k")
	for what, err := range map[string]error{
		"send":     workflow.Send(r.ctx, r.eng, key, never, 1),
		"cancel":   r.eng.Cancel(r.ctx, key),
		"resume":   r.eng.Resume(r.ctx, key),
		"reset":    r.eng.Reset(r.ctx, key, journal.ResetRequest{From: "~start"}),
		"reset at": r.eng.ResetAt(r.ctx, key, journal.ResetRequest{From: "~start"}, engine.RunAt{}),
		"move":     r.eng.Move(r.ctx, key, 1),
		"wait":     second(r.eng.Wait(r.ctx, key)),
		"plan":     second(r.eng.PlanReset(r.ctx, key, journal.ResetRequest{From: "~start"})),
	} {
		if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "not kept") {
			t.Errorf("%s by a key that is not kept: %v", what, err)
		}
	}
	info, err := r.eng.Info(r.ctx, key)
	if err != nil || info.Ref.ID != h.Ref().ID || info.Status != workflow.StatusWaiting || info.Attempt != 1 {
		t.Fatalf("%+v, %v", info, err)
	}
	// A typed handle made from a key keeps to the run it finds first.
	byKey := fl.Attach(r.eng, key)
	if _, err := byKey.Info(r.ctx); err != nil {
		t.Fatal(err)
	}
	if err := workflow.Send(r.ctx, r.eng, info.Ref, never, 7); err != nil {
		t.Fatal(err)
	}
	if out, err := byKey.Result(r.ctx); out != 7 || err != nil {
		t.Error(out, err)
	}
}

// Once the history of a run is pruned its kept key still names it: whoever acts
// on it learns that the run is over, not that the key was not kept.
func TestAKeptKeyOfAPrunedRun(t *testing.T) {
	never := workflow.NewSignal[int]("never")
	fl := workflow.Define("short", func(workflow.Ctx, int) (int, error) { return 7, nil }, workflow.Accepts(never))
	r := newRig(t)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, 1, workflow.Key("k"), workflow.KeepKey())
	if err != nil {
		t.Fatal(err)
	}
	if out, err := h.Result(r.ctx); out != 7 || err != nil {
		t.Fatal(out, err)
	}
	if n, err := r.eng.Prune(r.ctx, time.Now().Add(time.Hour), 10); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	key := fl.Key("k")
	for what, err := range map[string]error{
		"send":   workflow.Send(r.ctx, r.eng, key, never, 1),
		"cancel": r.eng.Cancel(r.ctx, key),
		"wait":   second(r.eng.Wait(r.ctx, key)),
		"handle": second(fl.Attach(r.eng, key).Result(r.ctx)),
	} {
		if !errors.Is(err, workflow.ErrRunEnded) || !strings.Contains(err.Error(), "pruned") {
			t.Errorf("%s: %v", what, err)
		}
	}
}

func second[T any](_ T, err error) error { return err }
