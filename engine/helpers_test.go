package engine_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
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
	r.eng = engine.New(r.be, append([]engine.Option{engine.Poll(10 * time.Millisecond), logTo(r.log)}, opts...)...)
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
func (r *rig) engine(opts ...engine.Option) *engine.Engine {
	base := []engine.Option{engine.Poll(10 * time.Millisecond), logTo(r.log)}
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
		if err := stopped(r.t, done); err != nil && !errors.Is(err, context.Canceled) {
			r.t.Errorf("worker: %v", err)
		}
	})
}

// waitMax is the longest a test waits for one thing before it fails.
const waitMax = 30 * time.Second

// recv receives from ch, and fails the test when nothing comes.
func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitMax):
		t.Fatalf("waited %v for %s", waitMax, what)
		panic("unreachable")
	}
}

// stopped is recv for a worker told to stop: it says what still runs.
func stopped(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(waitMax):
		buf := make([]byte, 1<<16)
		t.Fatalf("the worker did not stop in %v:\n%s", waitMax, buf[:runtime.Stack(buf, true)])
		return nil
	}
}

// hold keeps a step that ignores its ctx until release is closed, or the test
// is over: a test that failed before its release still ends.
func hold(t *testing.T, release <-chan struct{}) {
	select {
	case <-release:
	case <-t.Context().Done():
	case <-time.After(waitMax):
		t.Errorf("a step was held for %v", waitMax)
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

// within waits until cond holds, and reports whether it did before limit was
// over or ctx ended. It asks cond again at each change something here told of, and at no
// other time: what cond reads must tell (changed, a toldCount, a toldFlag, a Backend, a
// syncBuf, an observer of notices), or the wait ends at its limit. A step, a
// backend or an observer calls it, which may not end the test as eventually
// does.
func within(ctx context.Context, limit time.Duration, cond func() bool) bool {
	over := time.After(limit)
	for {
		next := news.next() // before cond looks: a change after its look is not missed
		if cond() {
			return true
		}
		select {
		case <-next:
		case <-ctx.Done():
			return false
		case <-over:
			return false
		}
	}
}

// news is where everything a test waits on tells of its changes.
var news broadcast

// changed tells every wait to look again.
func changed() { news.tell() }

// broadcast wakes all who wait for the next change.
type broadcast struct {
	mu sync.Mutex
	ch chan struct{} // nil: nobody waits
}

// next returns a channel that is closed at the next tell.
func (b *broadcast) next() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ch == nil {
		b.ch = make(chan struct{})
	}
	return b.ch
}

func (b *broadcast) tell() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ch != nil {
		close(b.ch)
		b.ch = nil
	}
}

// toldCount is a counter that tells when it grows.
type toldCount struct{ n atomic.Int64 }

func (c *toldCount) Load() int64 { return c.n.Load() }
func (c *toldCount) Add(d int64) int64 {
	defer changed()
	return c.n.Add(d)
}

// toldFlag is a bool that tells when it is set.
type toldFlag struct{ v atomic.Bool }

func (f *toldFlag) Load() bool { return f.v.Load() }
func (f *toldFlag) Store(v bool) {
	f.v.Store(v)
	changed()
}

// fakeClock is a clock.Fake that tells when a timer is set or stopped: who
// waits for the clock is ready to be moved on.
type fakeClock struct{ *clock.Fake }

func (c *fakeClock) NewTimer(d time.Duration) clock.Timer {
	defer changed()
	return fakeTimer{c.Fake.NewTimer(d)}
}

type fakeTimer struct{ clock.Timer }

func (t fakeTimer) Stop() bool {
	defer changed()
	return t.Timer.Stop()
}

// Backend is the memory backend, which tells of each write. A claim that found
// nothing changed nothing, and is not told: see looks.
type Backend struct{ *memory.Backend }

func newBackend(opts ...memory.Option) *Backend { return &Backend{memory.New(opts...)} }

func (b *Backend) Create(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
	defer changed()
	return b.Backend.Create(ctx, runs...)
}

func (b *Backend) Claim(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	got, cs, err := b.Backend.Claim(ctx, q)
	if len(got)+len(cs) > 0 {
		changed()
	}
	return got, cs, err
}

func (b *Backend) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Settle(ctx, l, s)
}

func (b *Backend) Put(ctx context.Context, run workflow.RunID, l journal.Lease, recs ...journal.Record) error {
	defer changed()
	return b.Backend.Put(ctx, run, l, recs...)
}

func (b *Backend) Admit(ctx context.Context, a backend.Admission) (bool, []journal.Change, error) {
	defer changed()
	return b.Backend.Admit(ctx, a)
}

func (b *Backend) Reset(ctx context.Context, run workflow.RunID, l journal.Lease, req journal.ResetRequest) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Reset(ctx, run, l, req)
}

func (b *Backend) Deliver(ctx context.Context, run workflow.RunID, sig journal.Record) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Deliver(ctx, run, sig)
}

func (b *Backend) Resume(ctx context.Context, run workflow.RunID) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Resume(ctx, run)
}

func (b *Backend) Cancel(ctx context.Context, run workflow.RunID) ([]journal.Change, error) {
	defer changed()
	return b.Backend.Cancel(ctx, run)
}

func (b *Backend) CancelMatching(ctx context.Context, q backend.RunQuery) (int, []journal.Change, error) {
	defer changed()
	return b.Backend.CancelMatching(ctx, q)
}

func (b *Backend) Advance(ctx context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (bool, error) {
	defer changed()
	return b.Backend.Advance(ctx, flow, name, prev, next, tick, run)
}

// looks is a backend that counts the claims that begin: a worker's looks for
// work. A test that says a worker does not do a thing waits for a few of its
// looks, however long they take, and not for a time.
type looks struct {
	*Backend
	begun toldCount
	full  toldCount // looks with no room to claim into: every slot taken, or a drain
	mu    sync.Mutex
	by    map[string]int // begun, by node
}

func (b *looks) Claim(ctx context.Context, q backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	b.begun.Add(1)
	if q.Max == 0 {
		b.full.Add(1)
	}
	b.mu.Lock()
	if b.by == nil {
		b.by = map[string]int{}
	}
	b.by[q.Node]++
	b.mu.Unlock()
	changed()
	return b.Backend.Claim(ctx, q)
}

func (b *looks) of(node string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.by[node]
}

// more waits until each node began n more looks: all but the last of them are
// over by then. It gives up when ctx ends.
func (b *looks) more(ctx context.Context, n int, nodes ...string) bool {
	for _, node := range nodes {
		from := b.of(node)
		if !within(ctx, waitMax, func() bool { return b.of(node) >= from+n }) {
			return false
		}
	}
	return true
}

// newLooksRig is newRig on a backend that counts looks, its engine the node "n".
func newLooksRig(t *testing.T) (*rig, *looks) {
	t.Helper()
	r := newRig(t)
	b := &looks{Backend: r.be}
	r.eng = engine.New(b, engine.Poll(10*time.Millisecond), logTo(r.log), engine.Node("n"))
	return r, b
}

func defs(ds ...workflow.Definition) []workflow.Definition { return ds }

type in struct{ ID string }
type out struct{ N int }
