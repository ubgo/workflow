package recorder_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/recorder"
)

var t0 = time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)

type order struct {
	ID     string `json:"id"`
	Secret string `json:"secret"`
}

type receipt struct {
	Total  int    `json:"total"`
	Secret string `json:"secret"`
}

// greet saves a call and an event, and ends done.
var greet = workflow.Define("greet", func(ctx workflow.Ctx, in order) (receipt, error) {
	r, err := workflow.Run(ctx, "price", func(context.Context) (receipt, error) { return receipt{Total: 42, Secret: "s3"}, nil })
	if err != nil {
		return receipt{}, err
	}
	if err := workflow.Event(ctx, "note", "priced", workflow.Attrs(slogString("token", "tok-1"))); err != nil {
		return receipt{}, err
	}
	return r, nil
})

// flaky fails its call while broken is set, for good.
var broken atomic.Bool

var flaky = workflow.Define("flaky", func(ctx workflow.Ctx, in order) (receipt, error) {
	return workflow.Run(ctx, "charge", func(context.Context) (receipt, error) {
		if broken.Load() {
			return receipt{}, workflow.Permanent(errors.New("card 4242 declined"))
		}
		return receipt{Total: 1}, nil
	})
})

// rig is a memory engine on a fake clock with a recorder on it.
type rig struct {
	t     *testing.T
	ctx   context.Context
	c     *clock.Fake
	be    *memory.Backend
	eng   *engine.Engine
	rec   *recorder.Recorder
	store *recorder.MemoryStore
	errs  *opErrors
	wg    sync.WaitGroup
	w     *engine.Worker // the worker r.worker started last; nil: the engine's
}

// opErrors collects what WithOnError was told.
type opErrors struct {
	mu  sync.Mutex
	ops map[recorder.WriteOp]int
}

func (e *opErrors) add(op recorder.WriteOp, _ error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ops[op]++
}

func (e *opErrors) count(op recorder.WriteOp) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ops[op]
}

type rigOpts struct {
	rec      []recorder.Option
	noRun    bool // do not start the recorder's writer
	noWorker bool
	observe  bool // false: the engine has no observer
}

func newRig(t *testing.T, o rigOpts, defs ...workflow.Definition) *rig {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	r := &rig{t: t, ctx: ctx, c: clock.NewFake(t0), store: recorder.NewMemoryStore(), errs: &opErrors{ops: map[recorder.WriteOp]int{}}}
	r.be = memory.New(memory.WithClock(r.c))
	opts := append([]recorder.Option{recorder.WithClock(r.c), recorder.WithOnError(r.errs.add)}, o.rec...)
	rec, err := recorder.New(r.store, opts...)
	if err != nil {
		t.Fatal(err)
	}
	r.rec = rec
	engOpts := []engine.Option{engine.Clock(r.c)}
	if o.observe {
		engOpts = append(engOpts, engine.Observe(rec.Observer()))
	}
	r.eng = engine.New(r.be, engOpts...)
	runCtx, stop := context.WithCancel(ctx)
	if !o.noWorker {
		w := r.eng.Worker()
		if err := w.Register(defs...); err != nil {
			t.Fatal(err)
		}
		r.wg.Add(1)
		go func() { defer r.wg.Done(); _ = w.Start(runCtx) }()
	}
	if !o.noRun {
		r.wg.Add(1)
		go func() { defer r.wg.Done(); _ = rec.Run(runCtx) }()
	}
	t.Cleanup(func() {
		stop()
		r.wg.Wait()
		cancel()
	})
	return r
}

// worker starts a worker for defs; stop stops it and waits for it (the
// test's end stops it too).
func (r *rig) worker(defs ...workflow.Definition) (stop func()) {
	r.t.Helper()
	w := r.eng.Worker()
	if err := w.Register(defs...); err != nil {
		r.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(r.ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = w.Start(ctx) }()
	r.w = w // the engine keeps a stopped worker in its list, so Engine.Idle would wait on it
	stopped := sync.OnceFunc(func() { cancel(); <-done })
	r.t.Cleanup(stopped)
	return stopped
}

// settle waits until the engine is idle and the recorder wrote everything.
func (r *rig) settle() {
	r.t.Helper()
	var target idler = r.eng
	if r.w != nil {
		target = r.w
	}
	if err := idle(r.ctx, target); err != nil {
		r.t.Fatal(err)
	}
	if err := r.rec.Flush(r.ctx); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) reconciler(opts ...recorder.ReconcileOption) *recorder.Reconciler {
	r.t.Helper()
	src, err := recorder.FromEngine(r.eng)
	if err != nil {
		r.t.Fatal(err)
	}
	rc, err := r.rec.Reconciler(src, opts...)
	if err != nil {
		r.t.Fatal(err)
	}
	return rc
}

func (r *rig) once(rc *recorder.Reconciler) recorder.Report {
	r.t.Helper()
	rep, err := rc.Once(r.ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	return rep
}

func (r *rig) run(id workflow.RunID) recorder.Run {
	r.t.Helper()
	got, err := r.store.Run(r.ctx, id)
	if err != nil {
		r.t.Fatal(err)
	}
	return got
}

// call finds a call by key in its newest attempt.
func call(run recorder.Run, key string) (recorder.Call, bool) {
	var out recorder.Call
	found := false
	for _, c := range run.Calls {
		if c.Key == key && (!found || c.Attempt > out.Attempt) {
			out, found = c, true
		}
	}
	return out, found
}

// engineOnly is a backend with no optional ability.
type engineOnly struct{ backend.Backend }

func engineNew(be backend.Backend) *engine.Engine { return engine.New(be) }

// noQuery is the memory backend declaring the query ability off.
type noQuery struct{ *memory.Backend }

func (b noQuery) Has(c backend.Capability) bool { return c != backend.CapQuery && b.Backend.Has(c) }

// idler is an engine or one worker.
type idler interface {
	Idle(ctx context.Context) error
}

// idle waits until the engine is idle. Worker.Idle needs two loop steps after
// it is called but wakes the loop once, so a worker already waiting in its
// select can run one step and then sleep on the fake clock for good; a second,
// short Idle call now and then wakes the loop again until the first returns.
func idle(ctx context.Context, eng idler) error {
	done := make(chan error, 1)
	go func() { done <- eng.Idle(ctx) }()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			return err
		case <-tick.C:
			poke, cancel := context.WithTimeout(ctx, time.Millisecond)
			_ = eng.Idle(poke)
			cancel()
		}
	}
}
