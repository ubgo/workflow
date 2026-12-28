package engine_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// passLog keeps every status notice an Observer got, per run, in order.
type passLog struct {
	mu  sync.Mutex
	by  map[workflow.RunID][]journal.Observed
	bad func(o journal.Observed) // set: called first, may panic
}

func newPassLog() *passLog { return &passLog{by: map[workflow.RunID][]journal.Observed{}} }

func (l *passLog) observe(o journal.Observed) {
	if o.Status == "" && o.Left == "" { // a record notice
		return
	}
	l.mu.Lock()
	l.by[o.Run] = append(l.by[o.Run], o)
	bad := l.bad
	l.mu.Unlock()
	if bad != nil {
		bad(o)
	}
}

// passEnd is what one pass end said: why it left and, when settled, the status.
type passEnd struct {
	left   journal.PassLeft
	status journal.RunStatus
}

// ends checks the rule (every running notice is followed by exactly one
// notice with Left, before the next running notice of that run, and none
// is left open) and returns every end seen.
func (l *passLog) ends(t *testing.T) []passEnd {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var all []passEnd
	for run, seen := range l.by {
		open := false
		for i, o := range seen {
			switch {
			case o.Left != "" && o.Status == journal.RunRunning:
				t.Errorf("run %s notice %d: a running notice says it left (%s)", run, i, o.Left)
			case o.Status == journal.RunRunning:
				if open {
					t.Errorf("run %s notice %d: a pass started before the last one ended: %v", run, i, seen)
				}
				open = true
			case o.Left != "":
				if !open {
					t.Errorf("run %s notice %d: a pass ended (%s) that never started: %v", run, i, o.Left, seen)
				}
				open = false
				e := passEnd{left: o.Left}
				if o.Left == journal.PassSettled {
					e.status = o.Status
				} else if o.Status != "" {
					t.Errorf("run %s notice %d: an end that settled nothing has status %s", run, i, o.Status)
				}
				all = append(all, e)
			}
		}
		if open {
			t.Errorf("run %s: a pass started and never ended: %v", run, seen)
		}
	}
	return all
}

// saw waits until an end like want has been told.
func (l *passLog) saw(r *rig, want passEnd) {
	r.t.Helper()
	r.eventually("a pass that ended "+string(want.left)+" "+string(want.status), func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, seen := range l.by {
			for _, o := range seen {
				if o.Left == want.left && (want.status == "" || o.Status == want.status) {
					return true
				}
			}
		}
		return false
	})
}

// settleFault wraps memory: its first Settle is refused with err and changes
// nothing.
type settleFault struct {
	*memory.Backend
	err error
	hit atomic.Bool
}

func (f *settleFault) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) error {
	if f.err != nil && f.hit.CompareAndSwap(false, true) {
		return f.err
	}
	return f.Backend.Settle(ctx, l, s)
}

// Every way a pass can end tells its Observers exactly once, after the
// running notice and before the next one: the end has Left and, when the
// pass settled, the status it wrote.
func TestEveryPassEndsOnce(t *testing.T) {
	for name, way := range passWays() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newPassLog()
			r := newRig(t)
			want := way(r, l)
			l.saw(r, want)
			r.idle(r.eng)
			l.ends(t)
		})
	}
}

// wayFlow starts fl on a worker of an engine over be (r.be when nil) and
// returns the handle.
func wayStart[In, Out any](r *rig, l *passLog, be engine.Backend, fl workflow.Flow[In, Out], v In, opts ...engine.Option) workflow.Handle[Out] {
	r.t.Helper()
	if be == nil {
		be = r.be
	}
	base := []engine.Option{engine.Poll(10 * time.Millisecond), engine.Log(r.log), engine.Observe(l.observe), engine.GiveBackDelay(20 * time.Millisecond)}
	r.eng = engine.New(be, append(base, opts...)...)
	r.worker(r.eng, defs(fl))
	h, err := fl.Start(r.ctx, r.eng, v)
	if err != nil {
		r.t.Fatal(err)
	}
	return h
}

// passWays are every way a pass can end, each run by its own rig.
func passWays() map[string]func(r *rig, l *passLog) passEnd {
	ways := settledWays()
	for name, way := range unsettledWays() {
		ways[name] = way
	}
	return ways
}

// settledWays are the pass ends that settle a status.
func settledWays() map[string]func(r *rig, l *passLog) passEnd {
	sig := workflow.NewSignal[string]("go")
	return map[string]func(r *rig, l *passLog) passEnd{
		"done": func(r *rig, l *passLog) passEnd {
			var n atomic.Int32
			wayStart(r, l, nil, plain("done", &n), in{})
			return passEnd{journal.PassSettled, journal.RunDone}
		},
		"failed": func(r *rig, l *passLog) passEnd {
			wayStart(r, l, nil, workflow.Define("failed", func(ctx workflow.Ctx, v in) (out, error) {
				return out{}, workflow.Permanent(errors.New("declined"))
			}), in{})
			return passEnd{journal.PassSettled, journal.RunFailed}
		},
		"changed": func(r *rig, l *passLog) passEnd {
			type was struct{ Born string }
			type now struct{ Born time.Time }
			started := workflow.Define("changed", func(ctx workflow.Ctx, v was) (int, error) { return 1, nil })
			runs := workflow.Define("changed", func(ctx workflow.Ctx, v now) (int, error) { return 1, nil })
			r.eng = engine.New(r.be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Observe(l.observe))
			r.worker(r.eng, defs(runs))
			if _, err := started.Start(r.ctx, r.engine(), was{Born: "monday"}); err != nil {
				r.t.Fatal(err)
			}
			return passEnd{journal.PassSettled, journal.RunChanged}
		},
		"cancelled": func(r *rig, l *passLog) passEnd {
			wayStart(r, l, nil, workflow.Define("cancelled", func(ctx workflow.Ctx, v in) (out, error) {
				return workflow.Run(ctx, "slow", func(c context.Context) (out, error) {
					<-c.Done()
					return out{}, c.Err()
				})
			}, workflow.Timeout(200*time.Millisecond)), in{})
			return passEnd{journal.PassSettled, journal.RunCancelled}
		},
		"waiting": func(r *rig, l *passLog) passEnd {
			wayStart(r, l, nil, workflow.Define("waiting", func(ctx workflow.Ctx, v in) (out, error) {
				_, err := workflow.Wait(ctx, "go", sig)
				return out{}, err
			}, workflow.Accepts(sig)), in{})
			return passEnd{journal.PassSettled, journal.RunWaiting}
		},
		"retried": func(r *rig, l *passLog) passEnd {
			var n atomic.Int32
			wayStart(r, l, nil, workflow.Define("retried", func(ctx workflow.Ctx, v in) (out, error) {
				if n.Add(1) == 1 {
					return out{}, errors.New("not yet")
				}
				return out{N: 1}, nil
			}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 2, Initial: 30 * time.Millisecond})), in{})
			l.saw(r, passEnd{journal.PassSettled, journal.RunQueued})
			return passEnd{journal.PassSettled, journal.RunDone}
		},
		"snoozed": func(r *rig, l *passLog) passEnd {
			var n atomic.Int32
			wayStart(r, l, nil, workflow.Define("snoozed", func(ctx workflow.Ctx, v in) (out, error) {
				if n.Add(1) == 1 {
					return out{}, workflow.Snooze(30 * time.Millisecond)
				}
				return out{N: 1}, nil
			}), in{})
			l.saw(r, passEnd{journal.PassSettled, journal.RunQueued})
			return passEnd{journal.PassSettled, journal.RunDone}
		},
		"continued": func(r *rig, l *passLog) passEnd {
			self := workflow.Ref[int, int]("continued")
			wayStart(r, l, nil, workflow.Define("continued", func(ctx workflow.Ctx, n int) (int, error) {
				if n == 1 {
					return 2, nil
				}
				return 0, self.ContinueAsNew(ctx, 1)
			}), 0)
			l.saw(r, passEnd{journal.PassSettled, journal.RunDone})
			return passEnd{journal.PassSettled, journal.RunQueued}
		},
	}
}

// unsettledWays are the pass ends that settle nothing.
func unsettledWays() map[string]func(r *rig, l *passLog) passEnd {
	return map[string]func(r *rig, l *passLog) passEnd{
		"observer panics": func(r *rig, l *passLog) passEnd {
			var once atomic.Bool
			l.bad = func(o journal.Observed) {
				if o.Status == journal.RunRunning && once.CompareAndSwap(false, true) {
					panic("observer broke")
				}
			}
			var n atomic.Int32
			wayStart(r, l, nil, plain("obs", &n), in{})
			l.saw(r, passEnd{journal.PassSettled, journal.RunDone})
			return passEnd{left: journal.PassGaveBack}
		},
		"codec down": func(r *rig, l *passLog) passEnd {
			return codecDown(r, l)
		},
		"lease lost": func(r *rig, l *passLog) passEnd {
			var n atomic.Int32
			be := &settleFault{Backend: r.be, err: journal.ErrLeaseLost}
			wayStart(r, l, be, plain("lost", &n), in{}, engine.Lease(1500*time.Millisecond))
			l.saw(r, passEnd{journal.PassSettled, journal.RunDone})
			return passEnd{left: journal.PassLeaseLost}
		},
		"settle failed": func(r *rig, l *passLog) passEnd {
			var n atomic.Int32
			be := &settleFault{Backend: r.be, err: errors.New("store unreachable")}
			wayStart(r, l, be, plain("unsettled", &n), in{}, engine.Lease(1500*time.Millisecond))
			l.saw(r, passEnd{journal.PassSettled, journal.RunDone})
			return passEnd{left: journal.PassSettleFailed}
		},
		"host stopped": func(r *rig, l *passLog) passEnd {
			return hostStopped(r, l)
		},
	}
}

// hostStopped stops a worker while its pass waits in a call; a second worker
// finishes the run.
func hostStopped(r *rig, l *passLog) passEnd {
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
	r.eng = engine.New(r.be, engine.Poll(10*time.Millisecond), engine.Log(r.log), engine.Observe(l.observe), engine.Grace(50*time.Millisecond))
	w := r.eng.Worker()
	if err := w.Register(fl); err != nil {
		r.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(r.ctx)
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	if _, err := fl.Start(r.ctx, r.eng, in{}); err != nil {
		r.t.Fatal(err)
	}
	<-entered
	cancel()
	<-done
	l.saw(r, passEnd{left: journal.PassStopped})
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
func codecDown(r *rig, l *passLog) passEnd {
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
	h := wayStart(r, l, nil, fl, in{}, engine.Codec(&flakyCodec{Codec: codec.JSON(), down: &down}))
	l.saw(r, passEnd{journal.PassSettled, journal.RunWaiting})
	down.Store(true)
	if err := workflow.Send(r.ctx, r.eng, h.Ref(), sig, "now"); err != nil {
		r.t.Fatal(err)
	}
	return passEnd{left: journal.PassGaveBack}
}
