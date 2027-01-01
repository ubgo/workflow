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
	} {
		t.Run(name, func(t *testing.T) {
			e := &exits{}
			opts, wopts := with(e)
			r := newRig(t, append(opts, engine.GiveBackDelay(20*time.Millisecond), engine.Lease(time.Minute))...)
			kid := tickFlow("kid")
			fl := workflow.Define("exits", func(ctx workflow.Ctx, v in) (out, error) {
				if _, err := workflow.Run(ctx, "one", func(context.Context) (int, error) { return 1, nil }); err != nil {
					return out{}, err
				}
				return workflow.Call(ctx, "kid", kid, v)
			}).LimitBy(1, func(in) string { return "acct:7" })
			r.worker(r.eng, defs(fl, kid), wopts...)
			h := startAll(r, fl, "a")[0]
			r.soon("the run is done", func() bool { return r.status(h.Ref()) == journal.RunDone })
			if e.n.Load() == 0 {
				t.Fatal("the code was never called")
			}
		})
	}
}
