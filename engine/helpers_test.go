package engine_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/memory"
)

// rig is one engine on a memory backend with workers started in the
// background, stopped when the test ends.
type rig struct {
	t   *testing.T
	ctx context.Context
	be  *memory.Backend
	eng *engine.Engine
	log *syncBuf
	fk  *clock.Fake // nil: the real clock
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// newRig makes a rig on the real clock, polling fast.
func newRig(t *testing.T, opts ...engine.Option) *rig {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	r := &rig{t: t, ctx: ctx, be: memory.New(), log: &syncBuf{}}
	r.eng = engine.New(r.be, append([]engine.Option{engine.Poll(10 * time.Millisecond), engine.Log(r.log)}, opts...)...)
	return r
}

// epoch is when fake-clock rigs start.
var epoch = time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC)

// newFakeRig makes a rig whose engine and backend share a fake clock.
func newFakeRig(t *testing.T, opts ...engine.Option) *rig {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	fk := clock.NewFake(epoch)
	r := &rig{t: t, ctx: ctx, be: memory.New(memory.WithClock(fk)), log: &syncBuf{}, fk: fk}
	r.eng = r.engine(opts...)
	return r
}

// engine makes another engine on the rig's backend and clock.
func (r *rig) engine(opts ...engine.Option) *engine.Engine {
	base := []engine.Option{engine.Poll(10 * time.Millisecond), engine.Log(r.log)}
	if r.fk != nil {
		base = append(base, engine.Clock(r.fk))
	}
	return engine.New(r.be, append(base, opts...)...)
}

// worker registers defs on a new worker of eng and starts it.
func (r *rig) worker(eng *engine.Engine, defs []workflow.Definition, opts ...engine.WorkerOption) *engine.Worker {
	r.t.Helper()
	w := eng.Worker(opts...)
	if err := w.Register(defs...); err != nil {
		r.t.Fatal(err)
	}
	r.run(w)
	return w
}

// run starts w until the test ends.
func (r *rig) run(w *engine.Worker) {
	ctx, cancel := context.WithCancel(r.ctx)
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	r.t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			r.t.Errorf("worker: %v", err)
		}
	})
}

// idle waits until every worker of eng has nothing to do.
func (r *rig) idle(eng *engine.Engine) {
	r.t.Helper()
	if err := eng.Idle(r.ctx); err != nil {
		r.t.Fatal(err)
	}
}

// advance moves the fake clock and lets the workers catch up.
func (r *rig) advance(d time.Duration) {
	r.t.Helper()
	r.fk.Advance(d)
	r.idle(r.eng)
}

// status reads a run's status.
func (r *rig) status(ref workflow.RunRef) workflow.RunStatus {
	r.t.Helper()
	row, err := r.eng.Get(r.ctx, ref)
	if err != nil {
		r.t.Fatal(err)
	}
	return row.Status
}

// eventually polls cond for up to 10 seconds.
func (r *rig) eventually(what string, cond func() bool) {
	r.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			r.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func defs(ds ...workflow.Definition) []workflow.Definition { return ds }

type in struct{ ID string }
type out struct{ N int }
