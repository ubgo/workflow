package engine_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// hangLease is the lease of the tests in which code of the app hangs: its time.
const hangLease = 300 * time.Millisecond

// errGaveUp is what code of the app says when its ctx ended: nothing of the ctx.
var errGaveUp = errors.New("the service did not answer")

// silent is a service that does not answer: whoever asks waits for the end of its ctx.
type silent struct{ asked atomic.Int32 }

func (s *silent) ask(ctx context.Context) error {
	s.asked.Add(1)
	changed()
	<-ctx.Done()
	return errGaveUp
}

// hangingCodec asks the service where hangs says so.
type hangingCodec struct {
	journal.Codec
	s     *silent
	hangs func(journal.CodecInfo) bool
}

func (c hangingCodec) Marshal(ctx context.Context, i journal.CodecInfo, v any) ([]byte, error) {
	if c.hangs(i) {
		return nil, c.s.ask(ctx)
	}
	return c.Codec.Marshal(ctx, i, v)
}

// asksFor is an interceptor that asks the service for the starts of one flow, as long as
// more says so.
func asksFor(flow string, s *silent, more func() bool) engine.Option {
	return engine.InterceptStart(func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow == flow && more() {
			return workflow.RunRef{}, s.ask(ctx)
		}
		return next(ctx, q)
	})
}

func always() bool { return true }

// The tick of one schedule never comes to its end, in an interceptor or in the codec, and
// the worker goes on with the runs of the other flows.
func TestATickThatHangsStopsNoOtherFlow(t *testing.T) {
	for name, opt := range map[string]func(*silent) engine.Option{
		"in an interceptor": func(s *silent) engine.Option { return asksFor("th-tick", s, always) },
		"in the codec": func(s *silent) engine.Option {
			return engine.Codec(hangingCodec{codec.JSON(), s, func(i journal.CodecInfo) bool { return i.Flow == "th-tick" }})
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := &silent{}
			r := newFakeRig(t, engine.Lease(hangLease), opt(s))
			tick, job := tickFlow("th-tick"), tickFlow("th-job")
			w := r.eng.Worker()
			if err := errors.Join(w.Register(tick, job), w.Schedule(workflow.Schedule(tick, "beat", everyMinute, in{ID: "x"}))); err != nil {
				t.Fatal(err)
			}
			r.run(w)
			r.idle(r.eng)
			r.fk.Advance(time.Minute)
			r.eventually("the tick that hangs", func() bool {
				r.fk.Advance(10 * time.Millisecond) // the worker may have begun its wait after the minute
				return s.asked.Load() > 0
			})
			for _, id := range []string{"first", "second", "third"} {
				h, err := job.Start(r.ctx, r.eng, in{ID: id})
				if err != nil {
					t.Fatal(err)
				}
				r.eventually("a job of another flow", func() bool { return r.status(h.Ref()) == journal.RunDone })
			}
		})
	}
}

// An interceptor that has no answer in its time has not said no: the tick is tried again,
// and starts its run.
func TestATickOutOfTimeIsTriedAgain(t *testing.T) {
	s := &silent{}
	r := newFakeRig(t, engine.Lease(hangLease), asksFor("ot-tick", s, func() bool { return s.asked.Load() < 2 }))
	fl := tickFlow("ot-tick")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	r.advance(time.Minute) // a worker with a tick that fails is not idle
	runs := r.runsOf("ot-tick")
	if len(runs) != 1 || !runs[0].Tick.Equal(epoch.Add(time.Minute)) || s.asked.Load() != 2 {
		t.Errorf("after %d tries without an answer: %+v", s.asked.Load(), runs)
	}
}

// So it is for a child: its parent is given back, and hears of no refusal.
func TestAChildOutOfTimeIsNotRefused(t *testing.T) {
	s := &silent{}
	r := newRig(t, engine.Lease(hangLease), engine.GiveBackDelay(20*time.Millisecond), asksFor("oc-kid", s, func() bool { return s.asked.Load() < 1 }))
	kid := tickFlow("oc-kid")
	par := workflow.Define("oc-par", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "k", kid, v) })
	r.worker(r.eng, defs(kid, par))
	h, err := par.Start(r.ctx, r.eng, in{ID: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(r.ctx); err != nil || got.N != 1 || s.asked.Load() != 1 {
		t.Errorf("after %d tries without an answer the parent ends with %+v, %v", s.asked.Load(), got, err)
	}
}

// Four schedules hang at every try. A fifth fires at its minute all the same, behind one
// of them at most.
func TestAScheduleThatFailsTakesItsTurnBehindTheOthers(t *testing.T) {
	s := &silent{}
	var fired []int32 // how many had hung when the good one fired
	goodFires := engine.InterceptStart(func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow == "fb-good" {
			fired = append(fired, s.asked.Load())
		}
		return next(ctx, q)
	})
	r := newFakeRig(t, engine.Lease(hangLease), goodFires, asksFor("fb-bad", s, always))
	bad, good := tickFlow("fb-bad"), tickFlow("fb-good")
	w := r.eng.Worker()
	if err := w.Register(bad, good); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b", "c", "d"} {
		if err := w.Schedule(workflow.Schedule(bad, name, everyMinute, in{ID: name})); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Schedule(workflow.Schedule(good, "z", everyMinute, in{ID: "z"})); err != nil {
		t.Fatal(err)
	}
	r.run(w)
	r.idle(r.eng)
	for minute := range 3 {
		r.fk.Advance(time.Minute)
		before := s.asked.Load()
		r.eventually("the good schedule", func() bool {
			r.fk.Advance(10 * time.Millisecond)
			return len(r.runsOf("fb-good")) > minute
		})
		if n := fired[minute] - before; minute > 0 && n > 1 { // in the first minute none has failed yet
			t.Errorf("minute %d: the good schedule waited for %d others, each a lease", minute, n)
		}
	}
	if n := len(r.runsOf("fb-bad")); n != 0 {
		t.Errorf("%d runs of the schedules that hang", n)
	}
}

// While a tick is under way the worker is not idle, Drain does not return, and neither
// does Start.
func TestATickUnderWayIsWaitedFor(t *testing.T) {
	const moment = 50 * time.Millisecond
	held := func(t *testing.T, others ...string) (r *rig, w *engine.Worker, began chan struct{}, release func(), done <-chan error, stop func()) {
		began, free := make(chan struct{}), make(chan struct{})
		release = sync.OnceFunc(func() { close(free) })
		var once sync.Once
		holds := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
			once.Do(func() { close(began) })
			hold(t, free) // it does not look at its ctx
			return next(ctx, q)
		}
		r = newFakeRig(t, engine.InterceptStart(holds))
		fl := tickFlow("uw-tick")
		w = r.eng.Worker()
		if err := errors.Join(w.Register(fl), w.Schedule(workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))); err != nil {
			t.Fatal(err)
		}
		for _, name := range others { // due at the same minute
			if err := w.Schedule(workflow.Schedule(fl, name, everyMinute, in{ID: name})); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(r.ctx)
		done = begin(ctx, w)
		t.Cleanup(cancel)
		t.Cleanup(release)
		r.idle(r.eng)
		r.fk.Advance(time.Minute)
		r.eng.Wake()
		recv(t, began, "the tick to begin")
		return r, w, began, release, done, cancel
	}
	t.Run("Idle", func(t *testing.T) {
		r, _, _, release, done, stop := held(t)
		ctx, cancel := context.WithTimeout(r.ctx, moment)
		defer cancel()
		if err := r.eng.Idle(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("idle in the middle of a tick: %v", err)
		}
		release()
		r.idle(r.eng)
		if n := len(r.runsOf("uw-tick")); n != 1 {
			t.Errorf("%d runs", n)
		}
		stop()
		_ = stopped(t, done)
	})
	t.Run("Drain", func(t *testing.T) {
		r, w, _, release, done, _ := held(t, "another")
		drained := make(chan error, 1)
		go func() { drained <- w.Drain(r.ctx) }()
		stays(t, drained, moment, "Drain")
		release()
		if err := recv(t, drained, "Drain"); err != nil {
			t.Error(err)
		}
		if n := len(r.runsOf("uw-tick")); n != 1 {
			t.Errorf("%d runs, want that of the tick under way: a worker that drains begins no other", n)
		}
		if err := stopped(t, done); err != nil {
			t.Error(err)
		}
	})
	t.Run("the end of Start", func(t *testing.T) {
		_, _, _, release, done, stop := held(t)
		stop()
		stays(t, done, moment, "Start")
		release()
		if err := stopped(t, done); !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
}

// stays fails the test when ch answers within d.
func stays(t *testing.T, ch <-chan error, d time.Duration, what string) {
	t.Helper()
	select {
	case err := <-ch:
		t.Fatalf("%s returned in the middle of a tick: %v", what, err)
	case <-time.After(d):
	}
}

// The codec goes silent in the middle of a pass: after one lease the run is given back, or
// the call whose result it was is tried again, and the run ends as it would have.
func TestACodecThatHangsInAPassLetsTheRunGo(t *testing.T) {
	calls := map[string]func(journal.CodecInfo) bool{
		"the result of the run":  func(i journal.CodecInfo) bool { return i.Payload == journal.PayloadOutput && i.Key == "" },
		"the result of a call":   func(i journal.CodecInfo) bool { return i.Payload == journal.PayloadOutput && i.Key == "work#0" },
		"the next generation":    func(i journal.CodecInfo) bool { return i.Payload == journal.PayloadInput && i.RunKey == "goes-on" },
		"the input of its child": func(i journal.CodecInfo) bool { return i.Payload == journal.PayloadInput && i.Flow == "ch-kid" },
	}
	twice := workflow.Retry(workflow.RetryPolicy{Attempts: 2, Initial: time.Millisecond}) // a result that could not be sealed is a failed try
	for name, hangs := range calls {
		t.Run(name, func(t *testing.T) {
			s := &silent{}
			ready := atomic.Bool{} // the start of the run itself is sealed under the ctx of the test
			c := hangingCodec{codec.JSON(), s, func(i journal.CodecInfo) bool { return ready.Load() && s.asked.Load() == 0 && hangs(i) }}
			r := newRig(t, engine.Lease(hangLease), engine.GiveBackDelay(20*time.Millisecond), engine.Codec(c))
			var worked atomic.Int32
			kid := tickFlow("ch-kid")
			fl := workflow.Define("ch-job", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Run(ctx, "work", func(context.Context) (out, error) { worked.Add(1); return out{N: 1}, nil }, twice); err != nil {
					return out{}, err
				}
				if v.ID == "first" {
					return out{}, workflow.Ref[in, out]("ch-job").ContinueAsNew(ctx, in{ID: "second"})
				}
				return workflow.Call(ctx, "kid", kid, v)
			})
			h, err := fl.Start(r.ctx, r.eng, in{ID: "first"}, workflow.Key("goes-on"))
			if err != nil {
				t.Fatal(err)
			}
			ready.Store(true)
			r.worker(r.eng, defs(fl, kid))
			r.eventually("the run to be done", func() bool { return r.status(h.Ref()) == journal.RunDone })
			if s.asked.Load() != 1 {
				t.Errorf("the codec hung %d times", s.asked.Load())
			}
			want := int32(2) // once in each generation
			if name == "the result of a call" {
				want++ // that try has no result
			}
			if n := worked.Load(); n != want {
				t.Errorf("the call ran %d times, want %d: what is saved is not done again", n, want)
			}
		})
	}
}

// A worker whose codec is silent for good can still be drained.
func TestDrainEndsWhileTheCodecHangs(t *testing.T) {
	s := &silent{}
	c := hangingCodec{codec.JSON(), s, func(i journal.CodecInfo) bool { return i.Payload == journal.PayloadOutput && i.Key == "" }}
	r := newRig(t, engine.Lease(hangLease), engine.Codec(c))
	fl := tickFlow("dc-job")
	w := r.eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	done := begin(r.ctx, w)
	h, err := fl.Start(r.ctx, r.eng, in{ID: "x"})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the codec to be asked", func() bool { return s.asked.Load() > 0 })
	if err := w.Drain(r.ctx); err != nil {
		t.Error(err)
	}
	if err := stopped(t, done); err != nil {
		t.Error(err)
	}
	if st := r.status(h.Ref()); !slices.Contains([]workflow.RunStatus{workflow.StatusQueued, workflow.StatusWaiting}, st) {
		t.Errorf("the run is %s, and another worker could do it", st)
	}
}

// And so can one whose ticks all hang: it waits for the one under way, though its loop goes
// on to look for work.
func TestDrainEndsWhileTheTicksHang(t *testing.T) {
	s := &silent{}
	r := newRig(t, engine.Lease(hangLease), asksFor("dt-tick", s, always))
	fl := tickFlow("dt-tick")
	w := r.eng.Worker()
	each := cron.Spec{Expr: "@every 1s"}
	if err := errors.Join(w.Register(fl), w.Schedule(workflow.Schedule(fl, "a", each, in{ID: "a"}), workflow.Schedule(fl, "b", each, in{ID: "b"}))); err != nil {
		t.Fatal(err)
	}
	done := begin(r.ctx, w)
	r.eventually("ticks that hang", func() bool { return s.asked.Load() > 1 })
	drained := make(chan error, 1)
	go func() { drained <- w.Drain(r.ctx) }()
	if err := recv(t, drained, "Drain"); err != nil {
		t.Error(err)
	}
	if err := stopped(t, done); err != nil {
		t.Error(err)
	}
}

// MaxOf and HeldOutside have the time of one lease: the cap that is saved stays, and
// the run comes in when HeldOutside answers again.
func TestLimitsThatHangLetTheRunGo(t *testing.T) {
	for name, opt := range map[string]func(*silent) engine.WorkerOption{
		"MaxOf": func(s *silent) engine.WorkerOption {
			return engine.MaxOf("lh:", func(ctx context.Context, _ string) (l backend.Limit, err error) { return l, s.ask(ctx) })
		},
		"HeldOutside": func(s *silent) engine.WorkerOption {
			return engine.HeldOutside(func(ctx context.Context, _ string) (int, error) {
				if s.asked.Load() > 0 {
					return 0, nil
				}
				return 0, s.ask(ctx)
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := &silent{}
			r := newRig(t, engine.Lease(hangLease), engine.GiveBackDelay(20*time.Millisecond))
			fl := tickFlow("lh-job").LimitBy(1, func(in) string { return "lh:one" })
			r.worker(r.eng, defs(fl), opt(s))
			h, err := fl.Start(r.ctx, r.eng, in{ID: "x"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := h.Result(r.ctx); err != nil || s.asked.Load() == 0 {
				t.Errorf("asked %d times: %v", s.asked.Load(), err)
			}
		})
	}
}

// A look at the run that gets no answer is given up after one lease, and the next one
// finds the result.
func TestAWaitWhoseReadHangsLooksAgain(t *testing.T) {
	r := newRig(t, engine.Lease(hangLease))
	h, err := tickFlow("hw-job").Start(r.ctx, r.eng, in{ID: "x"})
	if err != nil {
		t.Fatal(err)
	}
	r.worker(r.eng, defs(tickFlow("hw-job")))
	if _, err := h.Result(r.ctx); err != nil {
		t.Fatal(err)
	}
	f := once(hangs)
	eng := engine.New(&hooked{Backend: r.be, before: f.in("Get")}, engine.Lease(hangLease))
	ctx, cancel := context.WithTimeout(r.ctx, 20*time.Second)
	defer cancel()
	if o, err := eng.Wait(ctx, h.Ref()); err != nil || o.Status != workflow.StatusDone || !f.hit.Load() {
		t.Errorf("%+v, %v after a read that hung (%v), want the run done", o, err, f.hit.Load())
	}
}
