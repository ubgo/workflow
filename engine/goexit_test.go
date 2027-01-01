package engine_test

import (
	"context"
	"io"
	"log/slog"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// soon waits for something that a worker on the real clock does.
func (r *rig) soon(what string, cond func() bool) {
	r.t.Helper()
	for range 2000 {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.t.Fatalf("not seen within 10 seconds: %s\n%s", what, r.log.String())
}

// TestAnObserverThatEndsItsGoroutineEndsNoWorker: an observer ends its goroutine
// (runtime.Goexit, as FailNow of a test does) at the notice of a run that a claim
// ended. The loop of the worker makes that notice, and it must go on.
func TestAnObserverThatEndsItsGoroutineEndsNoWorker(t *testing.T) {
	r := newFakeRig(t)
	fl := tickFlow("exit")
	dead := startAll(r, fl, "dead")[0]
	cs, _, err := r.be.Claim(r.ctx, backend.ClaimRequest{Node: "gone", Max: 1, Lease: time.Minute, LiveWithin: time.Minute,
		Flows: map[string]backend.ServedFlow{"exit": {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil || len(cs) != 1 {
		t.Fatalf("the worker that dies claimed %d runs, %v; want one", len(cs), err)
	}
	if _, err := r.be.Cancel(r.ctx, dead.Ref().ID); err != nil {
		t.Fatal(err)
	}
	r.fk.Advance(2 * time.Minute) // its lease is over: the next claim ends the run

	var left atomic.Bool
	eng := r.engine(engine.Observe(func(o workflow.Observed) {
		if o.Run == dead.Ref().ID && o.Status == journal.RunCancelled {
			left.Store(true)
			runtime.Goexit()
		}
	}))
	w := eng.Worker()
	if err := w.Register(fl); err != nil {
		t.Fatal(err)
	}
	r.run(w)
	r.soon("the observer hears of the cancelled run", left.Load)
	next, err := fl.Start(r.ctx, eng, in{ID: "next"})
	if err != nil {
		t.Fatal(err)
	}
	r.soon("the worker runs the next run", func() bool { return r.status(next.Ref()) == journal.RunDone })
}

// exits ends the goroutine of its first call.
type exits struct{ n atomic.Int32 }

func (e *exits) call() {
	if e.n.Add(1) == 1 {
		runtime.Goexit()
	}
}

type exitCodec struct {
	journal.Codec
	*exits
}

func (c exitCodec) Unmarshal(ctx context.Context, i journal.CodecInfo, b []byte, v any) error {
	if i.Payload == journal.PayloadInput {
		c.call()
	}
	return c.Codec.Unmarshal(ctx, i, b, v)
}

type exitHandler struct {
	slog.Handler
	*exits
}

func (h exitHandler) Handle(ctx context.Context, rec slog.Record) error {
	h.call()
	return h.Handler.Handle(ctx, rec)
}

// exitBackend ends the goroutine in the first call of one of its methods.
type exitBackend struct {
	*Backend
	claim, renew, settle exits
}

func (b *exitBackend) Claim(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	b.claim.call()
	return b.Backend.Claim(ctx, q)
}

func (b *exitBackend) Renew(ctx context.Context, run workflow.RunID, l journal.Lease, d time.Duration) (bool, error) {
	b.renew.call()
	return b.Backend.Renew(ctx, run, l, d)
}

func (b *exitBackend) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	b.settle.call()
	return b.Backend.Settle(ctx, l, s)
}

// TestABackendThatEndsItsGoroutine: a claim, a renewal and a settle that end their
// goroutine, one after the other, are each tried again.
func TestABackendThatEndsItsGoroutine(t *testing.T) {
	r := newRig(t)
	be := &exitBackend{Backend: r.be}
	eng := r.engineOn(be, engine.Lease(600*time.Millisecond), engine.GiveBackDelay(20*time.Millisecond))
	fl := workflow.Define("slow", func(ctx workflow.Ctx, _ in) (out, error) {
		return workflow.Run(ctx, "work", func(context.Context) (out, error) {
			time.Sleep(400 * time.Millisecond) // longer than the third of a lease, when the renewal comes
			return out{N: 1}, nil
		})
	})
	r.worker(eng, defs(fl))
	h, err := fl.Start(r.ctx, eng, in{ID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	r.soon("the run is done", func() bool { return r.status(h.Ref()) == journal.RunDone })
	if c, n, s := be.claim.n.Load(), be.renew.n.Load(), be.settle.n.Load(); c < 2 || n < 1 || s < 2 {
		t.Fatalf("%d claims, %d renewals and %d settles, want two claims, one renewal and two settles at least", c, n, s)
	}
}

// TestACodecMayEndTheGoroutineOfTheApp: a Start outside a run calls the codec on the
// goroutine of its caller, which a codec of a test may end with FailNow.
func TestACodecMayEndTheGoroutineOfTheApp(t *testing.T) {
	r := newRig(t, engine.Codec(sealExit{codec.JSON()}))
	fl := tickFlow("never")
	ended := make(chan string, 1)
	go func() {
		how := "it ended"
		defer func() {
			if v := recover(); v != nil {
				how = "it panicked"
			}
			ended <- how
		}()
		_, _ = fl.Start(r.ctx, r.eng, in{ID: "a"})
		how = "Start returned"
	}()
	if how := <-ended; how != "it ended" {
		t.Fatalf("a codec ended the goroutine of its caller: %s", how)
	}
}

// sealExit ends the goroutine that seals an input.
type sealExit struct{ journal.Codec }

func (sealExit) Marshal(context.Context, journal.CodecInfo, any) ([]byte, error) {
	runtime.Goexit()
	return nil, nil
}

// TestHostCodeThatEndsItsGoroutine: whatever code of the app ends its goroutine, its
// run is done in the end, without waiting for the end of a lease.
func TestHostCodeThatEndsItsGoroutine(t *testing.T) {
	for name, with := range map[string]func(e *exits) ([]engine.Option, []engine.WorkerOption){
		"an observer": func(e *exits) ([]engine.Option, []engine.WorkerOption) {
			return []engine.Option{engine.Observe(func(o workflow.Observed) {
				if o.Status == journal.RunRunning {
					e.call()
				}
			})}, nil
		},
		"a hook before a try": func(e *exits) ([]engine.Option, []engine.WorkerOption) {
			return []engine.Option{engine.Hook(workflow.Hooks{Before: func(ctx context.Context, _ workflow.CallInfo) context.Context {
				e.call()
				return ctx
			}})}, nil
		},
		"a hook after a try": func(e *exits) ([]engine.Option, []engine.WorkerOption) {
			return []engine.Option{engine.Hook(workflow.Hooks{After: func(context.Context, workflow.CallInfo, workflow.CallResult) { e.call() }})}, nil
		},
		"a codec": func(e *exits) ([]engine.Option, []engine.WorkerOption) {
			return []engine.Option{engine.Codec(exitCodec{codec.JSON(), e})}, nil
		},
		"a log handler": func(e *exits) ([]engine.Option, []engine.WorkerOption) {
			h := exitHandler{slog.NewJSONHandler(io.Discard, nil), e}
			return []engine.Option{engine.Logger(slog.New(h)), engine.Observe(func(o workflow.Observed) {
				if o.Status == journal.RunRunning && e.n.Load() == 0 {
					panic("for a line in the log")
				}
			})}, nil
		},
		"MaxOf": func(e *exits) ([]engine.Option, []engine.WorkerOption) {
			return nil, []engine.WorkerOption{engine.MaxOf("acct:", func(context.Context, string) (backend.Limit, error) {
				e.call()
				return backend.MaxRuns(1), nil
			})}
		},
		"HeldOutside": func(e *exits) ([]engine.Option, []engine.WorkerOption) {
			return nil, []engine.WorkerOption{engine.HeldOutside(func(context.Context, string) (int, error) {
				e.call()
				return 0, nil
			})}
		},
		"a start interceptor": func(e *exits) ([]engine.Option, []engine.WorkerOption) {
			return []engine.Option{engine.InterceptStart(func(
				ctx context.Context, q workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error),
			) (workflow.RunRef, error) {
				if q.Flow == "kid" {
					e.call()
				}
				return next(ctx, q)
			})}, nil
		},
		"a start interceptor of a Start in a Run": func(e *exits) ([]engine.Option, []engine.WorkerOption) {
			return []engine.Option{engine.InterceptStart(func(
				ctx context.Context, q workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error),
			) (workflow.RunRef, error) {
				if q.Flow == "other" {
					e.call()
				}
				return next(ctx, q)
			})}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := &exits{}
			opts, wopts := with(e)
			r := newRig(t, append(opts, engine.GiveBackDelay(20*time.Millisecond), engine.Lease(time.Minute))...)
			kid, other := tickFlow("kid"), tickFlow("other")
			fl := workflow.Define("exits", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Run(ctx, "one", func(ctx context.Context) (int, error) {
					_, err := other.Start(ctx, r.eng, v)
					return 1, err
				}, workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: 10 * time.Millisecond})); err != nil {
					return out{}, err
				}
				return workflow.Call(ctx, "kid", kid, v)
			}).LimitBy(1, func(in) string { return "acct:7" })
			r.worker(r.eng, defs(fl, kid, other), wopts...)
			h := startAll(r, fl, "a")[0]
			r.soon("the run is done", func() bool { return r.status(h.Ref()) == journal.RunDone })
			if e.n.Load() == 0 {
				t.Fatal("the code was never called")
			}
		})
	}
}
