package engine_test

import (
	"errors"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// An option of a Call and a release that changes it while the child goes on.

// caller is a flow that calls a child, which waits for opsOK, and ends with -1 when the
// call gave up.
func caller(opts ...workflow.ChildOption) (parent, child workflow.Flow[in, out]) {
	child = workflow.Define("pair-child", func(ctx workflow.Ctx, _ in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", opsOK)
		return out{N: 1}, err
	}, workflow.Accepts(opsOK))
	parent = workflow.Define("pair-parent", func(ctx workflow.Ctx, v in) (out, error) {
		o, err := workflow.Call(ctx, "child", child, v, opts...)
		if errors.Is(err, workflow.ErrTimeout) {
			return out{N: -1}, nil
		}
		return o, err
	})
	return parent, child
}

// A release that changes the Timeout of a Call changes nothing for a call that was made
// before it: that one gives up at the time it was made with.
func TestTheTimeoutOfACallIsThatOfItsStart(t *testing.T) {
	for name, c := range map[string]struct{ was, is time.Duration }{"longer": {time.Hour, 5 * time.Hour}, "shorter": {3 * time.Hour, time.Hour}} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t)
			parent, child := caller(workflow.Timeout(c.was))
			stop := r.deploy(parent, child)
			h := startAll(r, parent, "a")[0]
			r.idle(r.eng)
			r.advance(time.Minute)
			stop()

			r.deploy(caller2(workflow.Timeout(c.is))...)
			r.advance(c.was - 2*time.Minute)
			r.is("before the time it was made with", h.Ref(), journal.RunWaiting)
			r.advance(2 * time.Minute)
			if o, err := h.Result(r.ctx); err != nil || o.N != -1 {
				t.Errorf("at the time it was made with the call gave %v, %v, want a timeout", o.N, err)
			}
			r.is("the child", r.only("pair-child"), journal.RunCancelled)
		})
	}
}

// caller2 is caller as what a deploy takes.
func caller2(opts ...workflow.ChildOption) []workflow.Definition {
	p, c := caller(opts...)
	return defs(p, c)
}

// Detach is part of what a call is saved as. A release that adds it, or takes it away, under
// the same version stops a run that made the call before as changed: it neither cancels
// the child nor lets it go unseen. With the code from before the run goes on.
func TestAChangedDetachStopsTheRunAsChanged(t *testing.T) {
	for name, c := range map[string]struct{ was, is []workflow.ChildOption }{
		"added":      {nil, []workflow.ChildOption{workflow.Detach()}},
		"taken away": {[]workflow.ChildOption{workflow.Detach()}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t)
			parent, child := caller(c.was...)
			stop := r.deploy(parent, child)
			h := startAll(r, parent, "a")[0]
			r.idle(r.eng)
			kid := r.only("pair-child")
			stop()

			stop = r.deploy(caller2(c.is...)...)
			r.ok(kid)
			r.idle(r.eng)
			r.is("the child", kid, journal.RunDone)
			r.is("its parent, on the changed code", h.Ref(), journal.RunChanged)
			stop()

			r.deploy(caller2(c.was...)...)
			if err := r.eng.Resume(r.ctx, h.Ref()); err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			if o, err := h.Result(r.ctx); err != nil || o.N != 1 {
				t.Errorf("on the code from before: %v, %v, want the answer of the child", o.N, err)
			}
			r.only("pair-child")
		})
	}
}
