package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

// emptyKeyText is what each place says that finds an empty limit key.
const emptyKeyText = "the limit key is empty: for work that has no key of its own, let the function of LimitBy return an id of that work"

func wantEmptyKey(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), emptyKeyText) {
		t.Errorf("%s: %v; want ErrMisuse and the text about an empty limit key", what, err)
	}
}

// byID limits a run by its input's ID, which a guest does not have.
func byID(v in) string { return v.ID }

// An empty limit key is refused where the run is started, and no run is made.
func TestAnEmptyLimitKeyIsRefusedAtTheStart(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("guest").LimitBy(5, byID)
	r.worker(r.eng, defs(fl))
	_, err := fl.Start(r.ctx, r.eng, in{})
	wantEmptyKey(t, "Start", err)
	_, err = workflow.Ref[in, out]("guest").Start(r.ctx, r.eng, in{})
	wantEmptyKey(t, "Start of a Ref beside the body", err)
	raw := workflow.StartRequest{Flow: "guest", Input: []byte(`{"ID":"a"}`)}
	for key, says := range map[string]string{"": emptyKeyText, "~schedule/x": "the library's", "a\x00b": "zero byte"} {
		raw.Limits = []journal.LimitKey{{Key: key, Max: 1}}
		if _, err := r.eng.Start(r.ctx, raw); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), says) {
			t.Errorf("Engine.Start with the limit key %q: %v", key, err)
		}
		if err := r.eng.SetLimit(r.ctx, key, backend.MaxRuns(1)); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), says) {
			t.Errorf("SetLimit of the key %q: %v", key, err)
		}
	}
	wantEmptyKey(t, "RunInline", second(workflow.RunInline(r.ctx, fl, in{})))
	page, err := r.eng.Query(r.ctx, backend.RunQuery{})
	if err != nil || len(page.Runs) != 0 {
		t.Errorf("%d runs were made, %v", len(page.Runs), err)
	}
}

// The parent gets the no of a child whose limit key is empty, on an engine and inline, and
// the other children of the Spawn run.
func TestAChildWithAnEmptyLimitKeyIsRefused(t *testing.T) {
	kid := tickFlow("guest-kid").LimitBy(5, byID)
	fl := workflow.Define("guest-family", func(ctx workflow.Ctx, _ in) (out, error) {
		_, err := workflow.Call(ctx, "one", kid, in{})
		if !errors.Is(err, workflow.ErrMisuse) {
			return out{}, fmt.Errorf("the Call does not say misuse: %w", err)
		}
		if !strings.Contains(err.Error(), emptyKeyText) {
			return out{}, err
		}
		g, err := workflow.Spawn(ctx, "all", kid, []in{{ID: "a"}, {}, {ID: "b"}})
		if err != nil {
			return out{}, err
		}
		res, err := workflow.Wait(ctx, "done", g.Done())
		if err != nil {
			return out{}, err
		}
		if e := res.Children[1].Err; !strings.Contains(e, emptyKeyText) {
			return out{}, errors.New("the child does not say why it was refused")
		}
		return out{N: 10*res.Succeeded + res.Failed}, nil
	})
	r := newRig(t)
	r.worker(r.eng, defs(fl, kid))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if o, err := h.Result(r.ctx); err != nil || o.N != 21 {
		t.Errorf("on the engine: %v, %v; want two done and one failed", o, err)
	}
	if o, err := workflow.RunInline(r.ctx, fl, in{ID: "p"}); err != nil || o.N != 21 {
		t.Errorf("inline: %v, %v; want two done and one failed", o, err)
	}
}

// ContinueAsNew with an input whose limit key is empty fails the generation that asks for
// it, also through a Ref, so a reset with better code repairs the run.
func TestContinueAsNewWithAnEmptyLimitKey(t *testing.T) {
	r := newRig(t)
	var mended atomic.Bool
	fl := workflow.Define("guest-loop", func(ctx workflow.Ctx, v in) (out, error) {
		if v.ID == "next" {
			return out{N: 2}, nil
		}
		next, err := workflow.Run(ctx, "next", func(context.Context) (in, error) {
			if mended.Load() {
				return in{ID: "next"}, nil
			}
			return in{}, nil
		})
		if err != nil {
			return out{}, err
		}
		return out{}, workflow.Ref[in, out]("guest-loop").ContinueAsNew(ctx, next)
	}).LimitBy(5, byID)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.Result(r.ctx)
	wantEmptyKey(t, "the run", err)
	if v, err := history.Read(r.ctx, r.be, h.Ref()); err != nil || v.Generation != 1 || v.Status != workflow.StatusFailed {
		t.Fatalf("generation %d is %s, %v; want the first one failed", v.Generation, v.Status, err)
	}
	mended.Store(true)
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: "next#0"}); err != nil {
		t.Fatal(err)
	}
	if o, err := h.Result(r.ctx); err != nil || o.N != 2 {
		t.Errorf("after the reset: %v, %v", o, err)
	}
}

// A schedule whose input gives an empty limit key, or a function that panics on it, is
// refused when it is declared. When another program declared it, its run fails after one
// claim and says why, and the schedule beside it fires.
func TestAScheduleWithAnEmptyLimitKey(t *testing.T) {
	r := newFakeRig(t)
	var asked atomic.Int32
	bad := tickFlow("guest-tick").LimitBy(5, func(v in) string { asked.Add(1); return v.ID })
	breaks := tickFlow("panic-tick").LimitBy(5, func(v in) string { panic("no key") })
	good := tickFlow("good-tick").LimitBy(5, func(in) string { return "good" })
	hourly := cron.Spec{Expr: "0 * * * *"}
	w := r.eng.Worker()
	if err := w.Register(bad, breaks, good); err != nil {
		t.Fatal(err)
	}
	wantEmptyKey(t, "Worker.Schedule", w.Schedule(workflow.Schedule(bad, "s", hourly, in{})))
	wantEmptyKey(t, "PutSchedule", r.eng.PutSchedule(r.ctx, workflow.Schedule(bad, "s", hourly, in{})))
	if err := w.Schedule(workflow.Schedule(breaks, "s", hourly, in{})); !errors.Is(err, workflow.ErrMisuse) || !strings.Contains(err.Error(), "no key") {
		t.Errorf("a schedule whose key function panics: %v", err)
	}
	other := r.engine() // has no body, so it cannot know
	for _, d := range []workflow.ScheduleDef{workflow.Schedule(bad, "s", hourly, in{}), workflow.Schedule(good, "s", hourly, in{})} {
		if err := other.PutSchedule(r.ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	asked.Store(0)
	r.run(w)
	r.idle(r.eng)
	r.advance(time.Hour)
	for flow, want := range map[string]workflow.RunStatus{"guest-tick": workflow.StatusFailed, "good-tick": workflow.StatusDone} {
		page, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: flow})
		if err != nil || len(page.Runs) != 1 || page.Runs[0].Status != want {
			t.Fatalf("the runs of %s: %+v, %v; want one that is %s", flow, page.Runs, err, want)
		}
		if want == workflow.StatusFailed {
			_, err := bad.Attach(r.eng, workflow.RunRef{ID: page.Runs[0].ID}).Result(r.ctx)
			wantEmptyKey(t, "the run of the tick", err)
		}
	}
	if n := asked.Load(); n != 1 {
		t.Errorf("the key function was asked %d times for the tick, want once", n)
	}
}
