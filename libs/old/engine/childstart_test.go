package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// startWay is how a parent starts its children: the answer is how many of two
// ended done, and what the failures said.
type startWay func(ctx workflow.Ctx, kid workflow.Flow[in, out]) (tally, error)

// tally is what a parent saw of its two children.
type tally struct {
	N    int
	Text string
}

var startWays = map[string]startWay{
	"call": func(ctx workflow.Ctx, kid workflow.Flow[in, out]) (tally, error) {
		o := tally{}
		for _, id := range []string{"a", "b"} {
			_, err := workflow.Call(ctx, "k-"+id, kid, in{ID: id})
			var ce *workflow.CallError
			switch {
			case err == nil:
				o.N++
			case errors.As(err, &ce):
				o.Text += ce.Error() + "\n"
			default:
				return o, err
			}
		}
		return o, nil
	},
	"spawn": func(ctx workflow.Ctx, kid workflow.Flow[in, out]) (tally, error) {
		g, err := workflow.Spawn(ctx, "s", kid, []in{{ID: "a"}, {ID: "b"}})
		if err != nil {
			return tally{}, err
		}
		res, err := workflow.Wait(ctx, "d", g.Done())
		if err != nil {
			return tally{}, err
		}
		o := tally{N: res.Succeeded}
		for _, c := range res.Children {
			if c.Status == journal.RunFailed {
				o.Text += c.Err + "\n"
			}
		}
		return o, nil
	},
}

// A child that will never start is a failed child of its Call or Spawn: the
// parent goes on, and its other child runs.
func TestRefusedChildStartFailsTheChild(t *testing.T) {
	kid := workflow.Define("cs-kid", func(ctx workflow.Ctx, v in) (out, error) { return out{N: 1}, nil })
	badKey := kid.LimitBy(1, func(v in) string {
		if v.ID == "b" {
			panic("no key for b")
		}
		return "k"
	})
	refuse := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow == "cs-kid" && strings.Contains(string(q.Input), `"b"`) {
			return workflow.RunRef{}, errBlocked
		}
		return next(ctx, q)
	}
	causes := map[string]struct {
		kid  workflow.Flow[in, out]
		opts []engine.Option
		says string
	}{
		"an interceptor's no":    {kid, []engine.Option{engine.InterceptStart(refuse)}, errBlocked.Error()},
		"a limit key that fails": {badKey, nil, "no key for b"},
	}
	for cause, c := range causes {
		for way, start := range startWays {
			t.Run(cause+"/"+way, func(t *testing.T) {
				t.Parallel()
				r := newRig(t, append(c.opts, engine.GiveBackDelay(20*time.Millisecond))...)
				var passes atomic.Int32
				par := workflow.Define("cs-par", func(ctx workflow.Ctx, v in) (tally, error) {
					passes.Add(1)
					return start(ctx, c.kid)
				})
				r.worker(r.eng, defs(c.kid, par))
				h, err := par.Start(r.ctx, r.eng, in{ID: "p"})
				if err != nil {
					t.Fatal(err)
				}
				got, err := h.Result(r.ctx)
				if err != nil || got.N != 1 || !strings.Contains(got.Text, c.says) {
					t.Fatalf("result %+v, %v; want one done and one failed with %q", got, err, c.says)
				}
				if kids := r.runsOf("cs-kid"); len(kids) != 1 {
					t.Errorf("%d child runs, want 1: a refused child makes none", len(kids))
				}
				if n := passes.Load(); n > 4 {
					t.Errorf("the parent ran %d passes", n)
				}
			})
		}
	}
}

// A child whose limit is full queues, whatever SkipWhenFull says: its parent
// wants it done.
func TestChildOfAFullLimitQueues(t *testing.T) {
	for way, start := range startWays {
		t.Run(way, func(t *testing.T) {
			release := make(chan struct{})
			kid := workflow.Define("cs-full", func(ctx workflow.Ctx, v in) (out, error) {
				return workflow.Run(ctx, "work", func(context.Context) (out, error) {
					if v.ID == "holder" {
						hold(t, release)
					}
					return out{N: 1}, nil
				})
			}).LimitBy(1, func(in) string { return "one" }, workflow.SkipWhenFull())
			r := newRig(t)
			par := workflow.Define("cs-fpar", func(ctx workflow.Ctx, v in) (tally, error) { return start(ctx, kid) })
			r.worker(r.eng, defs(kid, par))
			if _, err := kid.Start(r.ctx, r.eng, in{ID: "holder"}); err != nil {
				t.Fatal(err)
			}
			h, err := par.Start(r.ctx, r.eng, in{ID: "p"})
			if err != nil {
				t.Fatal(err)
			}
			r.eventually("a child queued behind the holder", func() bool { return len(r.runsOf("cs-full")) > 1 })
			close(release)
			if got, err := h.Result(r.ctx); err != nil || got.N != 2 {
				t.Fatalf("result %+v, %v; want both done", got, err)
			}
		})
	}
}

// A parent reset while its child still runs waits for the old attempt to end
// and then gets the end of the new one, whether the child's call honours its
// ctx or not.
func TestResetWhileTheChildRuns(t *testing.T) {
	for _, honours := range []bool{true, false} {
		for way, start := range startWays {
			t.Run(map[bool]string{true: "honours its ctx/", false: "ignores its ctx/"}[honours]+way, func(t *testing.T) {
				t.Parallel()
				r := newRig(t, engine.Lease(2*time.Second)) // the ask to stop comes with a renewal
				entered, release := make(chan struct{}, 9), make(chan struct{})
				var tries atomic.Int32
				kid := workflow.Define("cs-slow", func(ctx workflow.Ctx, v in) (out, error) {
					return workflow.Run(ctx, "work", func(ctx context.Context) (out, error) {
						if v.ID != "a" || tries.Add(1) > 1 {
							return out{N: 1}, nil
						}
						entered <- struct{}{}
						if honours {
							<-ctx.Done()
							return out{}, ctx.Err()
						}
						hold(t, release)
						return out{N: 1}, nil
					})
				})
				par := workflow.Define("cs-rpar", func(ctx workflow.Ctx, v in) (tally, error) { return start(ctx, kid) })
				r.worker(r.eng, defs(kid, par))
				h, err := par.Start(r.ctx, r.eng, in{ID: "p"})
				if err != nil {
					t.Fatal(err)
				}
				recv(t, entered, "the step")
				r.eventually("the parent parked", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
				from := map[string]string{"call": "k-a#0", "spawn": "s#0"}[way]
				if err := r.eng.Reset(r.ctx, h.Ref(), journal.ResetRequest{From: from}); err != nil {
					t.Fatal(err)
				}
				// the parent's next pass finds the child running, and waits for it
				r.eventually("the parent's pass", func() bool { s := r.status(h.Ref()); return s == journal.RunWaiting || s.Stopped() })
				if s := r.status(h.Ref()); !honours && s.Stopped() {
					t.Errorf("the parent is %s while the old attempt still works", s)
				}
				close(release)
				if got, err := h.Result(r.ctx); err != nil || got.N != 2 {
					t.Fatalf("result %+v, %v; want both done", got, err)
				}
				if n := tries.Load(); n < 2 {
					t.Errorf("the child worked %d times, want once more after the reset", n)
				}
			})
		}
	}
}
