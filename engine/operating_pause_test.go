package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A pause of a flow, or of its queue: the run that a worker executes goes on to
// its next wait, runs that start later queue, and so does a run whose signal comes.
// It is still there after a deploy an hour later. When it is lifted, each run goes
// on where it was, and makes each call once.
func TestAPauseOutlivesADeploy(t *testing.T) {
	for what, target := range map[string]backend.PauseTarget{"flow": {Flow: "ops-pause"}, "queue": {Queue: "slow"}} {
		t.Run(what, func(t *testing.T) {
			r := newFakeRig(t)
			entered, release := make(chan struct{}), make(chan struct{})
			var reserved, charged, shipped atomic.Int32
			count := func(ctx workflow.Ctx, id string, n *atomic.Int32, then func()) error {
				_, err := workflow.Run(ctx, id, func(context.Context) (out, error) {
					if n.Add(1) == 1 {
						then()
					}
					return out{}, nil
				})
				return err
			}
			fl := workflow.Define("ops-pause", func(ctx workflow.Ctx, _ in) (out, error) {
				if err := count(ctx, "reserve", &reserved, func() { close(entered); hold(t, release) }); err != nil {
					return out{}, err
				}
				if err := count(ctx, "charge", &charged, func() {}); err != nil {
					return out{}, err
				}
				if _, err := workflow.Wait(ctx, "ok", opsOK); err != nil {
					return out{}, err
				}
				return out{N: 1}, count(ctx, "ship", &shipped, func() {})
			}, workflow.Accepts(opsOK), workflow.Queue("slow"))
			made := func(when string, reserve, charge, ship int32) {
				t.Helper()
				if a, b, c := reserved.Load(), charged.Load(), shipped.Load(); a != reserve || b != charge || c != ship {
					t.Fatalf("%s: %d reserved, %d charged, %d shipped, want %d, %d, %d", when, a, b, c, reserve, charge, ship)
				}
			}
			stop := r.deploy(fl)
			first := startAll(r, fl, "a")[0]
			recv(t, entered, "the first call")
			if err := r.eng.Pause(r.ctx, target); err != nil {
				t.Fatal(err)
			}
			close(release)
			r.idle(r.eng)
			r.is("the run that was executed", first.Ref(), journal.RunWaiting)
			second := startAll(r, fl, "b")[0]
			r.ok(first.Ref())
			r.idle(r.eng)
			made("paused", 1, 1, 0)

			stop()
			r.deploy(fl)
			r.advance(time.Hour)
			r.is("paused, after a deploy", second.Ref(), journal.RunQueued)
			made("paused, after a deploy", 1, 1, 0)

			if err := r.eng.Unpause(r.ctx, target); err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			r.is("lifted", first.Ref(), journal.RunDone)
			r.is("lifted", second.Ref(), journal.RunWaiting)
			r.ok(second.Ref())
			r.idle(r.eng)
			r.is("lifted, with its signal", second.Ref(), journal.RunDone)
			made("lifted", 2, 2, 2)
		})
	}
}

// The time limits of waits go on during a pause. When it is lifted after the
// deadline, an answer that came before the deadline counts, and one that came at
// the deadline does not, though the runs look at both only now.
func TestTimeLimitsGoOnInAPause(t *testing.T) {
	r := newFakeRig(t)
	fl := workflow.Define("ops-limit", func(ctx workflow.Ctx, _ in) (out, error) {
		_, err := workflow.Wait(ctx, "ok", opsOK, workflow.Timeout(time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			return out{N: -1}, nil
		}
		return out{N: 1}, err
	}, workflow.Accepts(opsOK))
	r.deploy(fl)
	hs := startAll(r, fl, "early", "late", "never")
	r.idle(r.eng)
	target := backend.PauseTarget{Flow: "ops-limit"}
	if err := r.eng.Pause(r.ctx, target); err != nil {
		t.Fatal(err)
	}
	r.advance(30 * time.Minute)
	r.ok(hs[0].Ref())
	r.advance(30 * time.Minute)
	r.ok(hs[1].Ref())
	r.advance(time.Hour)
	for _, h := range hs {
		if s := r.status(h.Ref()); s.Stopped() {
			t.Fatalf("a run of the paused flow is %s", s)
		}
	}
	if err := r.eng.Unpause(r.ctx, target); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	for i, want := range []int{1, -1, -1} {
		r.is("lifted", hs[i].Ref(), journal.RunDone)
		if o, err := hs[i].Result(r.ctx); err != nil || o.N != want {
			t.Errorf("run %d: %v, %v, want %d", i, o.N, err, want)
		}
	}
}

// A limit set by hand below the number of runs that hold a place takes no place
// away. It stays after a restart with code that says another number, until
// somebody sets another one.
func TestALimitSetByHandStays(t *testing.T) {
	r := newFakeRig(t)
	const key = "ops:printer"
	printer := func(places int) workflow.Flow[in, out] {
		return workflow.Define("ops-print", func(ctx workflow.Ctx, _ in) (out, error) {
			_, err := workflow.Wait(ctx, "ok", opsOK)
			return out{N: 1}, err
		}, workflow.Accepts(opsOK)).LimitBy(places, func(in) string { return key })
	}
	stop := r.deploy(printer(3))
	hs := startAll(r, printer(3), "a", "b", "c")
	r.idle(r.eng)
	if err := r.eng.SetLimit(r.ctx, key, backend.MaxRuns(1)); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	for _, h := range hs {
		r.is("the limit is lower now", h.Ref(), journal.RunWaiting)
	}
	hs = append(hs, startAll(r, printer(3), "d")...)
	r.ok(hs[0].Ref())
	r.idle(r.eng)
	r.is("one ended", hs[0].Ref(), journal.RunDone)
	r.is("two still hold a place", hs[3].Ref(), journal.RunQueued)

	stop()
	r.deploy(printer(5))
	hs = append(hs, startAll(r, printer(5), "e")...)
	r.idle(r.eng)
	r.is("the new code says 5", hs[3].Ref(), journal.RunQueued)
	r.ok(hs[1].Ref())
	r.ok(hs[2].Ref())
	r.idle(r.eng)
	r.is("all three ended", hs[3].Ref(), journal.RunWaiting)
	r.is("the limit is still 1", hs[4].Ref(), journal.RunQueued)
	if _, l, err := r.be.Holding(r.ctx, key); err != nil || l != backend.MaxRuns(1) {
		t.Errorf("the limit reads %v, %v, want 1", l, err)
	}
	if err := r.eng.SetLimit(r.ctx, key, backend.MaxRuns(2)); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.is("somebody set 2", hs[4].Ref(), journal.RunWaiting)
}

// The Timeout of a whole run goes on during a pause too. A run whose time passed is
// cancelled when the pause is lifted, before it does anything, and cannot be reset.
func TestTheTimeoutOfARunGoesOnInAPause(t *testing.T) {
	r := newFakeRig(t)
	var charged atomic.Int32
	fl := workflow.Define("ops-whole", func(ctx workflow.Ctx, _ in) (out, error) {
		return workflow.Run(ctx, "charge", func(context.Context) (out, error) {
			charged.Add(1)
			return out{N: 1}, nil
		})
	}, workflow.Timeout(2*time.Hour))
	r.deploy(fl)
	target := backend.PauseTarget{Flow: "ops-whole"}
	if err := r.eng.Pause(r.ctx, target); err != nil {
		t.Fatal(err)
	}
	h := startAll(r, fl, "a")[0]
	r.advance(3 * time.Hour)
	r.is("paused, its time over", h.Ref(), journal.RunQueued)
	if err := r.eng.Unpause(r.ctx, target); err != nil {
		t.Fatal(err)
	}
	r.idle(r.eng)
	r.is("lifted", h.Ref(), journal.RunCancelled)
	if n := charged.Load(); n != 0 {
		t.Errorf("%d charges, want none", n)
	}
	if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: journal.FromStart}); !errors.Is(err, workflow.ErrRunEnded) {
		t.Errorf("the reset: %v, want ErrRunEnded", err)
	}
}
