package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// ears is a backend that counts its listeners. Each holds on until its ctx ends or cut is
// called.
type ears struct {
	backend.Backend
	mu        sync.Mutex
	now, ever int
	wake      func()        // of the newest listener
	broken    chan struct{} // closed: the connection of the listeners so far died
	hold      chan struct{} // nil: a listener whose ctx ended returns at once; else the next one waits for it
}

func newEars(be backend.Backend) *ears { return &ears{Backend: be, broken: make(chan struct{})} }

func (e *ears) Has(c backend.Capability) bool {
	return c == backend.CapNotify || e.Backend.(backend.Abilities).Has(c)
}

func (e *ears) Listen(ctx context.Context, wake func()) error {
	e.mu.Lock()
	e.now++
	e.ever++
	e.wake = wake
	broken := e.broken
	e.mu.Unlock()
	changed()
	defer changed() // after the count
	defer func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.now--
	}()
	select {
	case <-broken:
		return errors.New("listen: connection dropped")
	case <-ctx.Done():
	}
	e.mu.Lock()
	hold := e.hold
	e.hold = nil
	e.mu.Unlock()
	changed()
	if hold != nil {
		<-hold
	}
	return nil
}

func (e *ears) count() (now, ever int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.now, e.ever
}

// slow makes the next listener whose ctx ends wait until let is closed.
func (e *ears) slow() (let chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.hold = make(chan struct{})
	return e.hold
}

// cut ends the connections of all listeners so far.
func (e *ears) cut() {
	e.mu.Lock()
	defer e.mu.Unlock()
	close(e.broken)
	e.broken = make(chan struct{})
}

// ring is a notice from another process.
func (e *ears) ring() {
	e.mu.Lock()
	wake := e.wake
	e.mu.Unlock()
	wake()
}

// earRig is a rig on a fake clock, so no poll comes, whose engine has a worker for each of
// queues. The answers of their Starts come on ended, in that order.
func earRig(t *testing.T, queues ...string) (r *rig, be *ears, ws []*engine.Worker, ended []<-chan error) {
	t.Helper()
	r = newFakeRig(t)
	be = newEars(r.be)
	r.eng = r.engineOn(be, engine.Poll(time.Second))
	for _, q := range queues {
		w, end := earWorker(r, q)
		ws, ended = append(ws, w), append(ended, end)
		r.idle(r.eng)
	}
	return r, be, ws, ended
}

// earFlow does nothing.
var earFlow = workflow.Define("one.ear", func(workflow.Ctx, int) (int, error) { return 1, nil })

func earWorker(r *rig, queue string) (*engine.Worker, <-chan error) {
	r.t.Helper()
	w := r.eng.Worker(engine.Queues(queue))
	if err := w.Register(earFlow); err != nil {
		r.t.Fatal(err)
	}
	return w, begin(r.ctx, w)
}

// reached starts a run on each queue from another process, rings once, and waits for the runs.
func reached(r *rig, be *ears, queues ...string) {
	r.t.Helper()
	r.idle(r.eng)
	other := engine.New(r.be, engine.Clock(r.fk))
	var refs []workflow.RunRef
	for _, q := range queues {
		h, err := earFlow.Start(r.ctx, other, 1, workflow.Queue(q))
		if err != nil {
			r.t.Fatal(err)
		}
		refs = append(refs, h.Ref())
	}
	be.ring()
	for i, ref := range refs {
		r.eventually("the run on queue "+queues[i], func() bool { return r.status(ref) == workflow.StatusDone })
	}
}

func drainEar(r *rig, w *engine.Worker, ended <-chan error) {
	r.t.Helper()
	if err := w.Drain(r.ctx); err != nil {
		r.t.Fatal(err)
	}
	if err := stopped(r.t, ended); err != nil {
		r.t.Errorf("Start: %v", err)
	}
}

// TestWorkersShareOneListener: an engine listens once, however many workers it has, and the
// notice reaches them all. It goes on when the worker that opened it stops, and ends with
// the last one. Idle opens none.
func TestWorkersShareOneListener(t *testing.T) {
	queues := []string{"", "photos", "mails", "reports"}
	r, be, ws, ended := earRig(t, queues...)
	r.eventually("a listener", func() bool { now, _ := be.count(); return now > 0 })
	reached(r, be, queues...)
	drainEar(r, ws[0], ended[0])
	reached(r, be, queues[1:]...)
	for i, w := range ws[1:] {
		if now, _ := be.count(); now != 1 {
			t.Errorf("%d listeners beside %d workers, want 1", now, len(ws)-1-i)
		}
		drainEar(r, w, ended[i+1])
	}
	if now, ever := be.count(); now != 0 || ever != 1 {
		t.Errorf("%d workers of one engine opened %d listeners, %d are open at the end; want 1 and 0", len(ws), ever, now)
	}
}

// TestIdleAloneOpensNoListener: Engine.Idle with no worker, or with one that did not start.
func TestIdleAloneOpensNoListener(t *testing.T) {
	r, be, _, _ := earRig(t)
	r.idle(r.eng)
	r.eng.Worker()
	ctx, cancel := context.WithTimeout(r.ctx, 50*time.Millisecond)
	defer cancel()
	if err := r.eng.Idle(ctx); err == nil {
		t.Error("setting: Idle did not wait for the worker")
	}
	if _, ever := be.count(); ever != 0 {
		t.Errorf("%d listeners with no worker, want none", ever)
	}
}

// TestABrokenListenerIsOpenedOnceForAllWorkers: the connection dies while three workers go
// on. One new listener comes after a poll, and its notice reaches all three.
func TestABrokenListenerIsOpenedOnceForAllWorkers(t *testing.T) {
	queues := []string{"a", "b", "c"}
	r, be, ws, ended := earRig(t, queues...)
	r.eventually("a listener", func() bool { now, _ := be.count(); return now == 1 })
	be.cut()
	r.eventually("the new listener", func() bool {
		r.fk.Advance(time.Second)
		now, ever := be.count()
		return now == 1 && ever > 1
	})
	reached(r, be, queues...)
	for i, w := range ws {
		drainEar(r, w, ended[i])
	}
	if now, ever := be.count(); now != 0 || ever != 2 {
		t.Errorf("%d listeners were opened and %d are open, want 2 and 0", ever, now)
	}
}

// deafEars is a backend whose Listen always fails.
type deafEars struct {
	backend.Backend
	calls toldCount
}

func (d *deafEars) Has(c backend.Capability) bool { return c == backend.CapNotify }

func (d *deafEars) Listen(context.Context, func()) error {
	d.calls.Add(1)
	return errors.New("listen: refused")
}

// TestAListenerThatIsRefusedFillsNoLog: Listen is tried again after each poll, and the log
// says it once in a minute.
func TestAListenerThatIsRefusedFillsNoLog(t *testing.T) {
	r := newFakeRig(t)
	be := &deafEars{Backend: r.be}
	r.eng = r.engineOn(be, engine.Poll(time.Second))
	w, ended := earWorker(r, "")
	r.eventually("ten tries", func() bool { r.fk.Advance(time.Second); return be.calls.Load() >= 10 })
	drainEar(r, w, ended)
	if n := strings.Count(r.log.String(), "listen: refused"); n != 1 {
		t.Errorf("%d lines for %d tries, want one a minute", n, be.calls.Load())
	}
}

// TestAWorkerThatStartsAsTheLastOneStopsIsHeard: the listener of the last worker takes its
// time to end. A worker that starts meanwhile has one of its own, and the first Start
// still waits for the old one alone.
func TestAWorkerThatStartsAsTheLastOneStopsIsHeard(t *testing.T) {
	r, be, ws, ended := earRig(t, "")
	r.eventually("a listener", func() bool { now, _ := be.count(); return now == 1 })
	let := be.slow()
	if err := ws[0].Drain(r.ctx); err != nil {
		t.Fatal(err)
	}
	// Drain may return before the worker has left its listener, and the next one would share it
	r.eventually("the old listener to be closing", func() bool {
		be.mu.Lock()
		defer be.mu.Unlock()
		return be.hold == nil
	})
	next, nextEnded := earWorker(r, "")
	r.eventually("the listener of the next worker", func() bool { now, _ := be.count(); return now == 2 })
	select {
	case err := <-ended[0]:
		t.Errorf("the first Start returned (%v) while its listener was still open", err)
		close(let)
		return
	default:
	}
	close(let)
	if err := stopped(t, ended[0]); err != nil {
		t.Errorf("the first Start: %v", err)
	}
	reached(r, be, "")
	drainEar(r, next, nextEnded)
	if now, _ := be.count(); now != 0 {
		t.Errorf("%d listeners are left", now)
	}
}

// TestWorkersThatComeAndGoKeepOneListener: again and again the last worker stops while
// another one starts. The one that runs is always heard, and none is left at the end.
func TestWorkersThatComeAndGoKeepOneListener(t *testing.T) {
	be := newEars(memory.New())
	r := newRig(t)
	r.eng = r.engineOn(be, engine.Poll(time.Hour))
	last, lastEnded := earWorker(r, "")
	for i := range 200 {
		drained := make(chan error, 1)
		go func(w *engine.Worker) { drained <- w.Drain(r.ctx) }(last)
		next, nextEnded := earWorker(r, "")
		if err := errors.Join(<-drained, stopped(t, lastEnded)); err != nil {
			t.Fatal(err)
		}
		r.eventually("one listener beside the worker that runs", func() bool { now, _ := be.count(); return now == 1 })
		if t.Failed() {
			t.Fatalf("round %d", i)
		}
		last, lastEnded = next, nextEnded
	}
	drainEar(r, last, lastEnded)
	if now, _ := be.count(); now != 0 {
		t.Errorf("%d listeners are left", now)
	}
}
