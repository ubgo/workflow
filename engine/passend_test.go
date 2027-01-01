package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// A settle that fails is sent again while the lease holds: the job is over, and
// a run whose end is not saved does its work again.
func TestAFailedSettleIsSentAgain(t *testing.T) {
	r := newRig(t)
	f := once(fails)
	f.err = errors.New("connection reset by peer")
	eng := r.engineOn(&hooked{Backend: r.be, before: f.in("Settle")}, engine.Lease(6*time.Second))
	var n atomic.Int32
	fl := workflow.Define("again", func(workflow.Ctx, in) (out, error) { // no saved call hides a second pass
		return out{N: int(n.Add(1))}, nil
	})
	r.worker(eng, defs(fl))
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	if !f.hit.Load() || n.Load() != 1 {
		t.Fatalf("a settle failed: %v; the job ran %d times, want once", f.hit.Load(), n.Load())
	}
}

// A row that does not decode reads the same a moment later: the settle that needs one is
// sent once, and the log names the row.
func TestASettleThatNeedsADamagedRowIsSentOnce(t *testing.T) {
	r := newRig(t)
	var sent atomic.Int32
	eng := r.engineOn(&hooked{Backend: r.be, before: func(_ context.Context, method string) error {
		if method != "Settle" {
			return nil
		}
		sent.Add(1)
		return &backend.DamagedError{Names: []string{"the-parent"}, Err: errors.New("not JSON")}
	}}, engine.Lease(time.Hour))
	fl := workflow.Define("kid", func(workflow.Ctx, in) (out, error) { return out{}, nil })
	r.worker(eng, defs(fl))
	if _, err := fl.Start(r.ctx, eng, in{}); err != nil {
		t.Fatal(err)
	}
	if !within(r.ctx, waitMax, func() bool { return strings.Contains(r.log.String(), `"settle failed"`) }) {
		t.Fatalf("the settle was sent %d times, and the pass did not give up", sent.Load())
	}
	if log := r.log.String(); sent.Load() != 1 || !strings.Contains(log, `"level":"ERROR"`) || !strings.Contains(log, "the-parent") {
		t.Errorf("the settle was sent %d times, want once; the log: %s", sent.Load(), log)
	}
}

// The write that ends a pass needs the backend's clock. When that fails for a
// moment it is asked again while the lease holds: a finished job does not run a
// second time, and a run that is given back does not stay with its worker. The
// lease is longer than the test, so no other claim could make up for it.
func TestAFailedClockAtTheEndOfAPassIsAskedAgain(t *testing.T) {
	unarmed := func() *fault {
		f := once(fails)
		f.armed.Store(false)
		return f
	}
	t.Run("a settle", func(t *testing.T) {
		r, clock := newRig(t), unarmed()
		eng := r.engineOn(&hooked{Backend: r.be, before: clock.in("Now")}, engine.Lease(time.Hour))
		var n atomic.Int32
		fl := workflow.Define("timeless", func(workflow.Ctx, in) (out, error) {
			clock.armed.Store(true)
			return out{N: int(n.Add(1))}, nil
		})
		r.worker(eng, defs(fl))
		h, err := fl.Start(r.ctx, eng, in{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Result(r.ctx); err != nil || n.Load() != 1 || !clock.hit.Load() {
			t.Fatalf("%v; the job ran %d times, want once; the clock failed: %v", err, n.Load(), clock.hit.Load())
		}
	})
	t.Run("a give-back", func(t *testing.T) {
		r, clock := newRig(t), unarmed()
		eng := r.engineOn(&hooked{Backend: r.be, before: clock.in("Now")}, engine.Lease(time.Hour), engine.GiveBackDelay(time.Millisecond))
		var n atomic.Int32
		fl := plain("back", &n).LimitBy(1, func(in) string { return "back:k" })
		var asked atomic.Int32
		r.worker(eng, defs(fl), engine.HeldOutside(func(context.Context, string) (int, error) {
			if asked.Add(1) == 1 {
				clock.armed.Store(true)
				return 0, errors.New("the count is down")
			}
			return 0, nil
		}))
		h, err := fl.Start(r.ctx, eng, in{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Result(r.ctx); err != nil || !clock.hit.Load() {
			t.Fatalf("%v; the clock failed: %v", err, clock.hit.Load())
		}
	})
}

// Every way a pass can end tells its Observers exactly once, after its
// running notice: the end has Left and, when the
// pass settled, the status it wrote.
func TestEveryPassEndsOnce(t *testing.T) {
	for name, way := range passWays() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ns := &notices{}
			r := newRig(t)
			want := way(r, ns)
			ns.saw(r, want)
			r.idle(r.eng)
			ns.byPass(t)
		})
	}
	t.Run("overlapping", overlapping)
}

// wayStart starts fl on a worker of an engine over be (r.be when nil) and
// returns the handle.
func wayStart[In, Out any](r *rig, ns *notices, be backend.Backend, fl workflow.Flow[In, Out], v In, opts ...engine.Option) workflow.Handle[Out] {
	r.t.Helper()
	if be == nil {
		be = r.be
	}
	r.eng = r.engineOn(be, append([]engine.Option{engine.Observe(ns.observe), engine.Hook(ns.hooks()), engine.GiveBackDelay(20 * time.Millisecond)}, opts...)...)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, v)
	if err != nil {
		r.t.Fatal(err)
	}
	return h
}

// passWays are every way a pass can end, each run by its own rig.
func passWays() map[string]func(r *rig, ns *notices) passEnd {
	ways := settledWays()
	for name, way := range unsettledWays() {
		ways[name] = way
	}
	return ways
}

// settledWays are the pass ends that settle a status.
func settledWays() map[string]func(r *rig, ns *notices) passEnd {
	sig := workflow.NewSignal[string]("go")
	return map[string]func(r *rig, ns *notices) passEnd{
		"done": func(r *rig, ns *notices) passEnd {
			var n atomic.Int32
			wayStart(r, ns, nil, plain("done", &n), in{})
			return passEnd{journal.PassSettled, journal.RunDone}
		},
		"failed": func(r *rig, ns *notices) passEnd {
			wayStart(r, ns, nil, workflow.Define("failed", func(ctx workflow.Ctx, v in) (out, error) {
				return out{}, workflow.Permanent(errors.New("declined"))
			}), in{})
			return passEnd{journal.PassSettled, journal.RunFailed}
		},
		"changed": func(r *rig, ns *notices) passEnd {
			type was struct{ Born string }
			type now struct{ Born time.Time }
			started := workflow.Define("changed", func(ctx workflow.Ctx, v was) (int, error) { return 1, nil })
			runs := workflow.Define("changed", func(ctx workflow.Ctx, v now) (int, error) { return 1, nil })
			r.eng = r.engine(engine.Observe(ns.observe))
			r.worker(r.eng, defs(runs))
			if _, err := started.Start(r.ctx, r.engine(), was{Born: "monday"}); err != nil {
				r.t.Fatal(err)
			}
			return passEnd{journal.PassSettled, journal.RunChanged}
		},
		"cancelled": func(r *rig, ns *notices) passEnd {
			wayStart(r, ns, nil, workflow.Define("cancelled", func(ctx workflow.Ctx, v in) (out, error) {
				return workflow.Run(ctx, "slow", func(c context.Context) (out, error) {
					<-c.Done()
					return out{}, c.Err()
				})
			}, workflow.Timeout(time.Second)), in{}) // longer than a slow machine needs to claim it
			return passEnd{journal.PassSettled, journal.RunCancelled}
		},
		"waiting": func(r *rig, ns *notices) passEnd {
			wayStart(r, ns, nil, workflow.Define("waiting", func(ctx workflow.Ctx, v in) (out, error) {
				_, err := workflow.Wait(ctx, "go", sig)
				return out{}, err
			}, workflow.Accepts(sig)), in{})
			return passEnd{journal.PassSettled, journal.RunWaiting}
		},
		"retried": func(r *rig, ns *notices) passEnd {
			var n atomic.Int32
			wayStart(r, ns, nil, workflow.Define("retried", func(ctx workflow.Ctx, v in) (out, error) {
				if n.Add(1) == 1 {
					return out{}, errors.New("not yet")
				}
				return out{N: 1}, nil
			}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 2, Initial: 30 * time.Millisecond})), in{})
			ns.saw(r, passEnd{journal.PassSettled, journal.RunQueued})
			return passEnd{journal.PassSettled, journal.RunDone}
		},
		"snoozed": func(r *rig, ns *notices) passEnd {
			var n atomic.Int32
			wayStart(r, ns, nil, workflow.Define("snoozed", func(ctx workflow.Ctx, v in) (out, error) {
				if n.Add(1) == 1 {
					return out{}, workflow.Snooze(30 * time.Millisecond)
				}
				return out{N: 1}, nil
			}), in{})
			ns.saw(r, passEnd{journal.PassSettled, journal.RunQueued})
			return passEnd{journal.PassSettled, journal.RunDone}
		},
		"continued": func(r *rig, ns *notices) passEnd {
			self := workflow.Ref[int, int]("continued")
			wayStart(r, ns, nil, workflow.Define("continued", func(ctx workflow.Ctx, n int) (int, error) {
				if n == 1 {
					return 2, nil
				}
				return 0, self.ContinueAsNew(ctx, 1)
			}), 0)
			ns.saw(r, passEnd{journal.PassSettled, journal.RunDone})
			return passEnd{journal.PassSettled, journal.RunQueued}
		},
	}
}

// unsettledWays are the pass ends that settle nothing.
func unsettledWays() map[string]func(r *rig, ns *notices) passEnd {
	return map[string]func(r *rig, ns *notices) passEnd{
		"observer panics": func(r *rig, ns *notices) passEnd {
			var once atomic.Bool
			ns.after = func(o journal.Observed) {
				if o.Status == journal.RunRunning && once.CompareAndSwap(false, true) {
					panic("observer broke")
				}
			}
			var n atomic.Int32
			wayStart(r, ns, nil, plain("obs", &n), in{})
			ns.saw(r, passEnd{journal.PassSettled, journal.RunDone})
			return passEnd{left: journal.PassGaveBack}
		},
		"codec down": codecDown,
		"lease lost": func(r *rig, ns *notices) passEnd {
			var n atomic.Int32
			f := once(fails)
			f.err = journal.ErrLeaseLost
			wayStart(r, ns, &hooked{Backend: r.be, before: f.in("Settle")}, plain("lost", &n), in{}, engine.Lease(1500*time.Millisecond))
			ns.saw(r, passEnd{journal.PassSettled, journal.RunDone})
			return passEnd{left: journal.PassLeaseLost}
		},
		"settle failed": func(r *rig, ns *notices) passEnd {
			var n atomic.Int32
			var first atomic.Pointer[string] // the token of the first lease, under which every settle fails
			be := &hooked{Backend: r.be, settle: func(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
				first.CompareAndSwap(nil, &l.Token)
				if *first.Load() == l.Token {
					return nil, errors.New("store unreachable")
				}
				return r.be.Settle(ctx, l, s)
			}}
			wayStart(r, ns, be, plain("unsettled", &n), in{}, engine.Lease(1500*time.Millisecond))
			ns.saw(r, passEnd{journal.PassSettled, journal.RunDone})
			return passEnd{left: journal.PassSettleFailed}
		},
		"host stopped": hostStopped,
	}
}

// hostStopped stops a worker while its pass waits in a call; a second worker
// finishes the run.
func hostStopped(r *rig, ns *notices) passEnd {
	var n atomic.Int32
	entered := make(chan struct{})
	fl := workflow.Define("stopped", func(ctx workflow.Ctx, v in) (out, error) {
		return workflow.Run(ctx, "slow", func(c context.Context) (out, error) {
			if n.Add(1) == 1 {
				close(entered)
				<-c.Done()
				return out{}, c.Err()
			}
			return out{N: 1}, nil
		})
	})
	r.eng = r.engine(engine.Observe(ns.observe), engine.Hook(ns.hooks()), engine.Grace(50*time.Millisecond))
	w := r.eng.Worker()
	if err := w.Register(fl); err != nil {
		r.t.Fatal(err)
	}
	stop := r.stoppable(w)
	if _, err := fl.Start(r.ctx, r.eng, in{}); err != nil {
		r.t.Fatal(err)
	}
	recv(r.t, entered, "the step")
	stop()
	ns.saw(r, passEnd{left: journal.PassStopped})
	r.worker(r.eng, defs(fl))
	return passEnd{journal.PassSettled, journal.RunDone}
}

// flakyCodec is JSON that cannot open a saved record or signal while down:
// it lacks the key. A run's input still opens, so the pass starts.
type flakyCodec struct {
	journal.Codec
	down *atomic.Bool
}

func (c *flakyCodec) Unmarshal(ctx context.Context, i journal.CodecInfo, b []byte, v any) error {
	if c.down.Load() && i.Payload != journal.PayloadInput {
		return &journal.MissingKeyError{Need: "seal:k7"}
	}
	return c.Codec.Unmarshal(ctx, i, b, v)
}

// codecDown parks a run, loses the codec's key and wakes the run: its pass
// cannot read what the first one saved and is given back until a host has
// the key.
func codecDown(r *rig, ns *notices) passEnd {
	var down atomic.Bool
	sig := workflow.NewSignal[string]("go")
	fl := workflow.Define("codec", func(ctx workflow.Ctx, v in) (out, error) {
		o, err := workflow.Run(ctx, "one", func(context.Context) (out, error) { return out{N: 1}, nil })
		if err != nil {
			return out{}, err
		}
		_, err = workflow.Wait(ctx, "go", sig)
		return o, err
	}, workflow.Accepts(sig))
	h := wayStart(r, ns, nil, fl, in{}, engine.Codec(&flakyCodec{Codec: codec.JSON(), down: &down}))
	ns.saw(r, passEnd{journal.PassSettled, journal.RunWaiting})
	down.Store(true)
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), sig, "now"); err != nil {
		r.t.Fatal(err)
	}
	return passEnd{left: journal.PassGaveBack}
}

// A value of Progress is saved with the end of its pass: nobody sees it in the
// middle of a call, and everybody once the run waits or has ended.
func TestProgressIsSeenWhenThePassEnds(t *testing.T) {
	r := newFakeRig(t)
	inside, on := make(chan struct{}), make(chan struct{})
	fl := workflow.Define("shown", func(ctx workflow.Ctx, _ in) (string, error) {
		for i, id := range []string{"a", "b"} {
			if err := workflow.Progress(ctx, i+1); err != nil {
				return "", err
			}
			if _, err := workflow.Run(ctx, id, func(context.Context) (int, error) {
				inside <- struct{}{}
				<-on
				return 1, nil
			}); err != nil {
				return "", err
			}
			if err := workflow.Sleep(ctx, "nap-"+id, time.Hour); err != nil {
				return "", err
			}
		}
		return "", workflow.Progress(ctx, "all")
	})
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, in{ID: "x"})
	if err != nil {
		t.Fatal(err)
	}
	shows := func(when, want string) {
		t.Helper()
		if i, err := h.Info(r.ctx); err != nil || string(i.Progress) != want {
			t.Errorf("%s people see %q, want %q (%v)", when, i.Progress, want, err)
		}
	}
	<-inside
	shows("in the first call", "")
	on <- struct{}{}
	r.idle(r.eng)
	shows("while the run sleeps", "1")
	r.fk.Advance(time.Hour)
	<-inside
	shows("in the second call", "1")
	on <- struct{}{}
	r.idle(r.eng)
	shows("in the second sleep", "2")
	r.advance(time.Hour)
	r.idle(r.eng)
	shows("at the end", `"all"`)
}

// A branch that failed changes nothing when nobody asked for its error: the run
// ends done. The log says so, and stays silent when the body did ask.
func TestAnUnreadBranchErrorIsLogged(t *testing.T) {
	for name, asks := range map[string]bool{"nobody asks": false, "the body asks": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			fl := workflow.Define("lost", func(ctx workflow.Ctx, _ int) (string, error) {
				u := workflow.Go(ctx, func(ctx workflow.Ctx) (int, error) {
					return workflow.Run(ctx, "charge", func(context.Context) (int, error) { return 0, errors.New("card refused") })
				})
				if asks {
					_, _ = u.Get(ctx)
				}
				return "done", nil
			})
			r.worker(r.eng, []workflow.Definition{fl})
			h, err := fl.Start(r.ctx, r.eng, 1)
			if err != nil {
				t.Fatal(err)
			}
			r.idle(r.eng)
			if s := r.status(h.Ref()); s != workflow.StatusDone {
				t.Fatalf("the run is %s", s)
			}
			if said := strings.Contains(r.log.String(), `"call":"charge#0","err":"charge#0: card refused"`); said == asks {
				t.Errorf("the log names the error: %v; log:\n%s", said, r.log)
			}
		})
	}
}
