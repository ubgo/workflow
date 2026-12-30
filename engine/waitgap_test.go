package engine_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

// getCount counts the reads of one run.
type getCount struct {
	*memory.Backend
	id   atomic.Value // workflow.RunID
	gets atomic.Int64
	read func() // called after each of them
}

func (b *getCount) Get(ctx context.Context, ref workflow.RunRef) (backend.RunRow, error) {
	row, err := b.Backend.Get(ctx, ref)
	if ref.ID != "" && ref.ID == b.id.Load() {
		b.gets.Add(1)
		if b.read != nil {
			b.read()
		}
	}
	return row, err
}

// While other runs start and end, a caller that waits for a long one reads it now
// and then, not at each of their notices; its result still comes by notice.
func TestAWaitDoesNotLookAtEachNotice(t *testing.T) {
	r := newRig(t)
	be := &getCount{Backend: r.be}
	be.id.Store(workflow.RunID("none"))
	eng := engine.New(be, engine.Poll(time.Hour), engine.Log(r.log))
	long := workflow.Define("long", func(ctx workflow.Ctx, _ int) (int, error) { return 7, nil }) // nobody runs it yet
	h, err := long.Start(r.ctx, eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	be.id.Store(h.Ref().ID)
	got := make(chan int, 1)
	go func() {
		n, err := h.Result(r.ctx)
		if err != nil {
			t.Error(err)
		}
		got <- n
	}()
	r.eventually("the caller waits", func() bool { return be.gets.Load() > 0 })
	other := workflow.Define("other", func(ctx workflow.Ctx, _ int) (int, error) { return 0, nil })
	starts := 0
	each := time.NewTicker(200 * time.Microsecond)
	defer each.Stop()
	for began := time.Now(); time.Since(began) < time.Second; starts++ { // each start is a notice
		<-each.C
		if _, err := other.Start(r.ctx, eng, starts); err != nil {
			t.Fatal(err)
		}
	}
	// 1 s: the gap grows to 50 ms, and there are some 50 looks
	if n := be.gets.Load(); n < 5 || n > 100 {
		t.Errorf("%d reads of the run at %d notices in a second, want some 50", n, starts)
	}
	r.worker(eng, []workflow.Definition{long})
	if n := recv(t, got, "the result, by notice"); n != 7 {
		t.Errorf("got %d", n)
	}
}

// noisy makes eng tell of a start every 200 microseconds until stop is called.
func noisy(r *rig, eng *engine.Engine) (stop func()) {
	other := workflow.Define("other", func(ctx workflow.Ctx, _ int) (int, error) { return 0, nil })
	ctx, cancel := context.WithCancel(r.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for each := time.NewTicker(200 * time.Microsecond); ctx.Err() == nil; <-each.C {
			_, _ = other.Start(ctx, eng, 0)
		}
	}()
	return func() { cancel(); <-done }
}

// waited starts a run nobody works on, and answers how a caller's wait for it
// ends, once it has waited for a while beside the notices of other runs, so its
// looks are 50 ms apart.
func waited(t *testing.T, r *rig, eng *engine.Engine, ctx context.Context) (workflow.RunRef, <-chan error) {
	long := workflow.Define("long", func(ctx workflow.Ctx, _ int) (int, error) { return 7, nil })
	h, err := long.Start(r.ctx, eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { _, err := h.Result(ctx); ended <- err }()
	<-time.After(600 * time.Millisecond)
	return h.Ref(), ended
}

// A result that is there some time before the caller's deadline reaches it,
// whatever the notices before made it put off.
func TestAWaitLooksOnceMoreBeforeItsDeadline(t *testing.T) {
	r := newRig(t)
	eng := engine.New(r.be, engine.Poll(time.Hour), engine.Log(r.log))
	t.Cleanup(noisy(r, eng)) // after the parallel tests below
	for range 16 {           // the end falls anywhere in the pause
		t.Run("", func(t *testing.T) {
			t.Parallel()
			end := time.Now().Add(700 * time.Millisecond)
			ctx, cancel := context.WithDeadline(r.ctx, end)
			defer cancel()
			ref, ended := waited(t, r, eng, ctx)
			<-time.After(time.Until(end) - 25*time.Millisecond)
			if err := eng.Cancel(r.ctx, ref); err != nil {
				t.Fatal(err)
			}
			if time.Until(end) < 15*time.Millisecond {
				t.Skip("this machine is too slow to end the run in time")
			}
			if err := recv(t, ended, "the wait"); !errors.Is(err, workflow.ErrCancelled) {
				t.Errorf("the wait ended with %v, want the run's end", err)
			}
		})
	}
}

// A caller that gives up between two looks is answered at once, with no other look.
func TestAWaitEndsWithItsContext(t *testing.T) {
	r := newRig(t)
	be := &getCount{Backend: r.be}
	looked := make(chan struct{}, 1)
	be.read = func() {
		select {
		case looked <- struct{}{}:
		default:
		}
	}
	eng := engine.New(be, engine.Poll(time.Hour), engine.Log(r.log))
	defer noisy(r, eng)()
	why := errors.New("the caller left")
	var more int64
	for range 5 { // on a busy machine it may leave just as a look begins
		ctx, cancel := context.WithCancelCause(r.ctx)
		ref, ended := waited(t, r, eng, ctx)
		be.id.Store(ref.ID)
		recv(t, looked, "a look")
		<-time.After(10 * time.Millisecond) // the next one is 50 ms after it
		cancel(why)
		at := be.gets.Load()
		if err := recv(t, ended, "the wait"); !errors.Is(err, why) {
			t.Errorf("the wait ended with %v, want why its ctx ended", err)
		}
		if more = be.gets.Load() - at; more == 0 {
			return
		}
		be.id.Store(workflow.RunID("none"))
		select {
		case <-looked:
		default:
		}
	}
	t.Errorf("%d more looks after the caller left", more)
}

// A run that ends right after a look, before the caller waits for the next
// notice, is not missed: there may be no other notice.
func TestAWaitMissesNoNotice(t *testing.T) {
	r := newRig(t)
	be := &getCount{Backend: r.be}
	be.id.Store(workflow.RunID("none"))
	eng := engine.New(be, engine.Poll(time.Hour), engine.Log(r.log))
	long := workflow.Define("long", func(ctx workflow.Ctx, _ int) (int, error) { return 7, nil })
	h, err := long.Start(r.ctx, eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	var ended atomic.Bool
	be.read = func() {
		if ended.CompareAndSwap(false, true) { // Cancel reads the run too
			if err := eng.Cancel(r.ctx, h.Ref()); err != nil {
				t.Error(err)
			}
		}
	}
	be.id.Store(h.Ref().ID)
	ctx, cancel := context.WithTimeout(r.ctx, 5*time.Second)
	defer cancel()
	if _, err := h.Result(ctx); !errors.Is(err, workflow.ErrCancelled) {
		t.Errorf("the wait ended with %v, want the run's end", err)
	}
}
