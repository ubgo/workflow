package engine_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A limit and another option, while one of the two changes. What the store alone decides is
// in the cases pairs/ and limits/ of engine/backendtest.

// waitsUnder is a flow that waits for opsOK under a limit of max on the key "pair:x".
func waitsUnder(name string, max int, opts ...workflow.DefineOption) workflow.Flow[in, out] {
	return workflow.Define(name, func(ctx workflow.Ctx, _ in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", opsOK)
		return out{N: 1}, err
	}, append(opts, workflow.Accepts(opsOK))...).LimitBy(max, func(in) string { return "pair:x" })
}

// A release raises the maximum of LimitBy, or brings a MaxOf that answers more than
// SetLimit said, while runs wait for the key. They learn of it when a run of the key is
// let in, such as one that starts after the deploy, and then all go on.
func TestARaisedMaximumReachesWhoWaitsAtTheNextAdmission(t *testing.T) {
	for what, c := range map[string]struct {
		raised workflow.Flow[in, out]
		opts   []engine.WorkerOption
		byHand bool // SetLimit says 0, and no run holds the key
	}{
		"LimitBy": {raised: waitsUnder("raised", 5)},
		"MaxOf over SetLimit": {raised: waitsUnder("raised", 1), byHand: true, opts: []engine.WorkerOption{
			engine.MaxOf("pair:", func(context.Context, string) (backend.Limit, error) { return backend.MaxRuns(5), nil }),
		}},
	} {
		t.Run(what, func(t *testing.T) {
			r := newFakeRig(t)
			first := waitsUnder("raised", 1)
			if c.byHand {
				if err := r.eng.SetLimit(r.ctx, "pair:x", backend.MaxRuns(0)); err != nil {
					t.Fatal(err)
				}
			}
			stop := r.deploy(first)
			hs := startAll(r, first, "a")
			r.idle(r.eng) // it has the place before the others ask
			hs = append(hs, startAll(r, first, "b", "c")...)
			r.idle(r.eng)
			waiting := hs[1:]
			if c.byHand {
				waiting = hs
			}
			for _, h := range waiting {
				r.is("under the old maximum", h.Ref(), journal.RunQueued)
			}
			stop()

			r.eng = r.engine()
			r.worker(r.eng, defs(c.raised), c.opts...)
			r.advance(time.Hour)
			for _, h := range waiting {
				r.is("after the deploy, and no run was let in since", h.Ref(), journal.RunQueued)
			}
			hs = append(hs, startAll(r, c.raised, "d")...)
			r.idle(r.eng)
			for _, h := range hs {
				r.is("one run more was started", h.Ref(), journal.RunWaiting)
			}
		})
	}
}

// A release gives a flow a Timeout while its run waits for a full key. The run learns of it
// when the key lets it go on: then it ends cancelled, and does nothing.
func TestATimeoutAddedWhileARunWaitsForAFullKey(t *testing.T) {
	r := newFakeRig(t)
	holder := waitsUnder("holder", 1)
	timed := func(opts ...workflow.DefineOption) workflow.Flow[in, out] { return waitsUnder("timed", 1, opts...) }
	stop := r.deploy(holder, timed())
	h := startAll(r, holder, "h")[0]
	r.idle(r.eng)
	late := startAll(r, timed(), "a")[0]
	r.idle(r.eng)
	stop()

	r.deploy(holder, timed(workflow.Timeout(time.Hour)))
	r.advance(2 * time.Hour)
	r.is("past the new limit, at a full key", late.Ref(), journal.RunQueued)
	r.ok(h.Ref())
	r.idle(r.eng)
	r.is("the key is free", late.Ref(), journal.RunCancelled)
	if _, err := late.Result(r.ctx); !errors.Is(err, workflow.ErrTimeout) {
		t.Errorf("the run ended with %v, want ErrTimeout", err)
	}
}

// The run of a tick names the keys of LimitBy only from its first admission on. Until then a
// start with SkipWhenFull does not count it; from then on it does.
func TestSkipWhenFullCountsTheRunOfATickOnceItWasLetIn(t *testing.T) {
	r := newFakeRig(t)
	fl := workflow.Define("tick-skip", func(ctx workflow.Ctx, _ in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", opsOK)
		return out{}, err
	}, workflow.Accepts(opsOK)).LimitBy(1, func(in) string { return "pair:x" }, workflow.SkipWhenFull())
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "hourly", hourly, in{ID: "tick"}))
	r.idle(r.eng)
	target := backend.PauseTarget{Flow: "tick-skip"}
	if err := r.eng.Pause(r.ctx, target); err != nil {
		t.Fatal(err)
	}
	r.advance(time.Hour)
	tick := r.only("tick-skip")
	r.is("under the pause", tick, journal.RunQueued)
	beside := startAll(r, fl, "beside")[0]
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "more"}); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("a start beside one that waits: %v, want ErrSkipped", err)
	}
	if err := r.eng.Cancel(r.ctx, beside.Ref()); err != nil {
		t.Fatal(err)
	}
	if err := r.eng.Unpause(r.ctx, target); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.is("lifted", tick, journal.RunWaiting)
	if _, err := fl.Start(r.ctx, r.eng, in{ID: "more"}); !errors.Is(err, workflow.ErrSkipped) {
		t.Errorf("a start beside the run of the tick: %v, want ErrSkipped", err)
	}
}
