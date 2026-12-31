package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// chargeThenShip is a flow of one version: a saved call under the id first, a wait
// for opsOK, and the call "ship".
func chargeThenShip(version int, first string, charged, shipped *atomic.Int32) workflow.Flow[in, out] {
	return workflow.Define("ops-move", func(ctx workflow.Ctx, _ in) (out, error) {
		if _, err := workflow.Run(ctx, first, func(context.Context) (out, error) { return out{N: int(charged.Add(1))}, nil }); err != nil {
			return out{}, err
		}
		if _, err := workflow.Wait(ctx, "ok", opsOK); err != nil {
			return out{}, err
		}
		return workflow.Run(ctx, "ship", func(context.Context) (out, error) { return out{N: int(shipped.Add(1))}, nil })
	}, workflow.Version(version), workflow.Accepts(opsOK))
}

// A run moved to a version that makes other calls stops as changed before that
// version does anything. Moved back and resumed, it takes the signal that came
// meanwhile, and what it had paid is not paid again.
func TestAMoveThatDoesNotFitIsTakenBack(t *testing.T) {
	r := newFakeRig(t)
	var charged, shipped, paid, shippedByNew atomic.Int32
	v1, v2 := chargeThenShip(1, "charge", &charged, &shipped), chargeThenShip(2, "pay", &paid, &shippedByNew)
	r.deploy(v1, v2)
	h := startAll(r, v1, "a")[0]
	r.idle(r.eng)
	r.is("before the move", h.Ref(), journal.RunWaiting)

	if err := r.eng.Move(r.ctx, h.Ref(), 2); err != nil {
		t.Fatal(err)
	}
	r.ok(h.Ref())
	r.idle(r.eng)
	r.is("on the version that does not fit", h.Ref(), journal.RunChanged)
	if paid.Load() != 0 || shippedByNew.Load() != 0 {
		t.Errorf("the version that does not fit made %d and %d calls, want none", paid.Load(), shippedByNew.Load())
	}

	if err := r.eng.Move(r.ctx, h.Ref(), 1); err != nil {
		t.Fatal(err)
	}
	if err := r.eng.Resume(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.is("moved back and resumed", h.Ref(), journal.RunDone)
	if charged.Load() != 1 || shipped.Load() != 1 {
		t.Errorf("charged %d times and shipped %d, want once each", charged.Load(), shipped.Load())
	}
}

// A run started on version 2 is moved back to 1, whose body charges its card. Then only a
// body of version 2 is there that takes the runs of 1 too. Info still says 2, the version
// the run started on, so that body goes the way of 2, and the run stops as changed
// before the card is charged a second time.
func TestARunMovedBackAndServedByAnUpgrade(t *testing.T) {
	r := newFakeRig(t)
	var charged, shipped, paid, shippedByNew atomic.Int32
	v1, v2 := chargeThenShip(1, "charge", &charged, &shipped), chargeThenShip(2, "pay", &paid, &shippedByNew)
	stop := r.deploy(v1)
	h := startAll(r, v2, "a")[0]
	r.idle(r.eng)
	r.is("no body of version 2 is there", h.Ref(), journal.RunQueued)
	if err := r.eng.Move(r.ctx, h.Ref(), 1); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.is("charged by version 1", h.Ref(), journal.RunWaiting)
	stop()

	saw := 0
	stop = r.deploy(workflow.Define("ops-move", func(ctx workflow.Ctx, _ in) (out, error) {
		saw = workflow.Info(ctx).Version
		first, n := "charge", &charged
		if saw >= 2 {
			first, n = "pay", &paid
		}
		if _, err := workflow.Run(ctx, first, func(context.Context) (out, error) { return out{N: int(n.Add(1))}, nil }); err != nil {
			return out{}, err
		}
		_, err := workflow.Wait(ctx, "ok", opsOK)
		return out{}, err
	}, workflow.Version(2), workflow.UpgradeFrom(1), workflow.Accepts(opsOK)))
	r.ok(h.Ref())
	r.idle(r.eng)
	r.is("served by version 2 with UpgradeFrom", h.Ref(), journal.RunChanged)
	if saw != 2 || charged.Load() != 1 || paid.Load() != 0 {
		t.Errorf("Info said version %d, charged %d times by the old way and %d by the new one, want 2, once and never", saw, charged.Load(), paid.Load())
	}
	stop()

	r.deploy(v1)
	if err := r.eng.Resume(r.ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.is("version 1 is back, and the run resumed", h.Ref(), journal.RunDone)
	if charged.Load() != 1 || shipped.Load() != 1 {
		t.Errorf("charged %d times and shipped %d, want once each", charged.Load(), shipped.Load())
	}
}

// A Timeout for the whole run that a deploy adds counts for a run that is there
// too, from that run's start. A run that waits already learns of it at its next
// pass: it goes on waiting past the limit, and its signal then ends it cancelled,
// with nothing done after the wait.
func TestATimeoutThatADeployAdds(t *testing.T) {
	r := newFakeRig(t)
	var shipped atomic.Int32
	flow := func(opts ...workflow.DefineOption) workflow.Flow[in, out] {
		return workflow.Define("ops-timeout", func(ctx workflow.Ctx, _ in) (out, error) {
			if _, err := workflow.Wait(ctx, "ok", opsOK); err != nil {
				return out{}, err
			}
			return workflow.Run(ctx, "ship", func(context.Context) (out, error) { return out{N: int(shipped.Add(1))}, nil })
		}, append(opts, workflow.Accepts(opsOK))...)
	}
	stop := r.deploy(flow())
	hs := startAll(r, flow(), "in time", "too late")
	r.idle(r.eng)
	stop()

	r.deploy(flow(workflow.Timeout(time.Hour)))
	r.advance(30 * time.Minute)
	r.ok(hs[0].Ref())
	r.idle(r.eng) // the signal is taken before the clock goes on
	r.advance(90 * time.Minute)
	r.is("its signal came within the hour", hs[0].Ref(), journal.RunDone)
	r.is("past the limit, with no pass since the deploy", hs[1].Ref(), journal.RunWaiting)
	r.ok(hs[1].Ref())
	r.idle(r.eng)
	r.is("its signal came too late", hs[1].Ref(), journal.RunCancelled)
	if _, err := hs[1].Result(r.ctx); !errors.Is(err, workflow.ErrTimeout) {
		t.Errorf("the run ended with %v, want ErrTimeout", err)
	}
	if shipped.Load() != 1 {
		t.Errorf("%d calls after the wait, want 1 by the run in time", shipped.Load())
	}
}

// The parent's code calls a new version of the child flow while the parent waits
// for its child. The parent needs no version of its own for that: it takes the end
// of the child it has, which ran the old code, and starts no second one. A
// parent that starts later gets the new version.
func TestAChildsNewVersionWhileItsParentWaits(t *testing.T) {
	r := newFakeRig(t)
	child := func(version int) workflow.Flow[in, out] {
		return workflow.Define("ops-child", func(ctx workflow.Ctx, _ in) (out, error) {
			_, err := workflow.Wait(ctx, "ok", opsOK)
			return out{N: version}, err
		}, workflow.Version(version), workflow.Accepts(opsOK))
	}
	parent := func(version int) workflow.Flow[in, out] {
		return workflow.Define("ops-parent", func(ctx workflow.Ctx, v in) (out, error) {
			return workflow.Call(ctx, "label", child(version), v)
		})
	}
	stop := r.deploy(parent(1), child(1))
	old := startAll(r, parent(1), "a")[0]
	r.idle(r.eng)
	kid := r.only("ops-child")
	stop()

	r.deploy(parent(2), child(1), child(2))
	r.ok(kid)
	r.idle(r.eng)
	r.is("its child ended", old.Ref(), journal.RunDone)
	if o, err := old.Result(r.ctx); err != nil || o.N != 1 {
		t.Errorf("the parent got %v, %v, want the answer of version 1", o.N, err)
	}
	r.only("ops-child")

	later := startAll(r, parent(2), "b")[0]
	r.idle(r.eng)
	for _, run := range r.runsOf("ops-child") {
		if run.ID == kid.ID {
			continue
		}
		if run.Pin != 2 {
			t.Errorf("the child of a later parent runs version %d, want 2", run.Pin)
		}
		r.ok(workflow.RunRef{ID: run.ID})
	}
	r.idle(r.eng)
	if o, err := later.Result(r.ctx); err != nil || o.N != 2 {
		t.Errorf("the later parent got %v, %v, want the answer of version 2", o.N, err)
	}
}
