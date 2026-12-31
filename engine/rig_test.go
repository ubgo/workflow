package engine_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
)

// rig is one engine on a memory backend with workers started in the
// background, stopped when the test ends.
type rig struct {
	t   *testing.T
	ctx context.Context
	be  *Backend
	eng *engine.Engine
	log *syncBuf
	fk  *fakeClock // nil: the real clock
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	defer changed() // after the unlock
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// logTo sends the engine's log to w, one JSON object a line.
func logTo(w io.Writer) engine.Option { return engine.Logger(slog.New(slog.NewJSONHandler(w, nil))) }

// newRig makes a rig on the real clock, polling fast.
func newRig(t *testing.T, opts ...engine.Option) *rig {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	r := &rig{t: t, ctx: ctx, be: newBackend(), log: &syncBuf{}}
	r.eng = r.engine(opts...)
	return r
}

// epoch is when fake-clock rigs start.
var epoch = time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC)

// newFakeRig makes a rig whose engine and backend share a fake clock.
func newFakeRig(t *testing.T, opts ...engine.Option) *rig {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	fk := &fakeClock{clock.NewFake(epoch)}
	r := &rig{t: t, ctx: ctx, be: newBackend(memory.WithClock(fk)), log: &syncBuf{}, fk: fk}
	r.eng = r.engine(opts...)
	return r
}

// engine makes another engine on the rig's backend and clock.
func (r *rig) engine(opts ...engine.Option) *engine.Engine { return r.engineOn(r.be, opts...) }

// engineOn makes an engine as engine does, on another backend: a wrapper of the
// rig's, as a rule.
func (r *rig) engineOn(be backend.Backend, opts ...engine.Option) *engine.Engine {
	base := []engine.Option{engine.Poll(10 * time.Millisecond), logTo(r.log)}
	if r.fk != nil {
		base = append(base, engine.Clock(r.fk))
	}
	return engine.New(be, append(base, opts...)...)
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

// begin starts w, and its answer comes when it stopped: see stopped.
func begin(ctx context.Context, w *engine.Worker) <-chan error {
	done := make(chan error, 1)
	go func() { done <- w.Start(ctx) }()
	return done
}

// run starts w until the test ends.
func (r *rig) run(w *engine.Worker) {
	ctx, cancel := context.WithCancel(r.ctx)
	done := begin(ctx, w)
	r.t.Cleanup(func() {
		cancel()
		if err := stopped(r.t, done); err != nil && !errors.Is(err, context.Canceled) {
			r.t.Errorf("worker: %v", err)
		}
	})
}

// stoppable starts w and returns a function that stops it and waits.
func (r *rig) stoppable(w *engine.Worker) func() {
	ctx, cancel := context.WithCancel(r.ctx)
	done := begin(ctx, w)
	return func() {
		cancel()
		_ = stopped(r.t, done)
	}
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

// eventually waits up to 10 seconds until cond holds: see within.
func (r *rig) eventually(what string, cond func() bool) {
	r.t.Helper()
	if !within(r.ctx, 10*time.Second, cond) {
		r.t.Fatalf("timed out waiting for %s (it holds now: %v)", what, cond())
	}
}

// newLooksRig is newRig on a backend that counts looks, its engine the node "n".
func newLooksRig(t *testing.T) (*rig, *looks) {
	t.Helper()
	r := newRig(t)
	b := &looks{Backend: r.be}
	r.eng = r.engineOn(b, engine.Node("n"))
	return r, b
}

// childCount is the number of runs of flow.
func (r *rig) childCount(flow string) int {
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: flow})
	if err != nil {
		r.t.Fatal(err)
	}
	return len(p.Runs)
}

func (r *rig) failedOf(flow string) (ref workflow.RunRef) {
	r.t.Helper()
	r.eventually("a failed "+flow, func() bool {
		pg, _ := r.eng.Query(r.ctx, backend.RunQuery{Flow: flow, Statuses: []journal.RunStatus{journal.RunFailed}})
		for _, x := range pg.Runs {
			ref = workflow.RunRef{Flow: flow, ID: x.ID}
		}
		return ref.ID != ""
	})
	return ref
}

func (r *rig) only(flow string) workflow.RunRef {
	r.t.Helper()
	pg, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: flow})
	if err != nil || len(pg.Runs) != 1 {
		r.t.Fatal(flow, err, len(pg.Runs))
	}
	return workflow.RunRef{Flow: flow, ID: pg.Runs[0].ID}
}

// asks waits until a run stopped with a question, and returns its words.
func (r *rig) asks(ref workflow.RunRef) string {
	r.t.Helper()
	var v journal.View
	r.eventually("the stop of "+string(ref.ID), func() bool {
		var err error
		if v, err = history.Read(r.ctx, r.eng.Backend(), ref); err != nil {
			r.t.Fatal(err)
		}
		return v.Status == journal.RunChanged
	})
	if v.Err == nil || !strings.Contains(v.Err.Code, journal.CodeUnsettled) {
		r.t.Fatalf("run %s stopped with %+v, want a question", ref.ID, v.Err)
	}
	return v.Err.Msg
}

// runsOf lists the runs of a flow.
func (r *rig) runsOf(flow string) []backend.RunRow {
	r.t.Helper()
	p, err := r.eng.Query(r.ctx, backend.RunQuery{Flow: flow, Limit: 1000})
	if err != nil {
		r.t.Fatal(err)
	}
	return p.Runs
}

// scheduled starts a worker of eng with fl and the schedules.
func (r *rig) scheduled(eng *engine.Engine, fl workflow.Definition, ss ...workflow.ScheduleDef) *engine.Worker {
	r.t.Helper()
	w := eng.Worker()
	if err := w.Register(fl); err != nil {
		r.t.Fatal(err)
	}
	if err := w.Schedule(ss...); err != nil {
		r.t.Fatal(err)
	}
	r.run(w)
	return w
}
