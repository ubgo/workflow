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
)

// getCount counts the reads of one run.
type getCount struct {
	*Backend
	id   atomic.Value // workflow.RunID
	gets toldCount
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
	eng := r.engineOn(be, engine.Poll(time.Hour))
	long := workflow.Define("long", func(ctx workflow.Ctx, _ int) (int, error) { return 7, nil }) // nobody runs it yet
	h, err := long.Start(r.ctx, eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	var noisy atomic.Bool
	noisy.Store(true)
	be.read = func() { // so that a caller that looks at each notice looks without end
		if noisy.Load() {
			eng.Wake()
		}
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
	const starts = 5000
	most, i, began := 100*starts, 0, time.Now()
	for ; i < starts || be.gets.Load() < 5 && i < most; i++ { // each start is a notice
		if _, err := other.Start(r.ctx, eng, i); err != nil {
			t.Fatal(err)
		}
	}
	// the looks are ever further apart: some 100 up to the 50 ms, and then 20 a second
	if n := be.gets.Load(); n < 5 || n > max(int64(i/10), 200+40*int64(time.Since(began).Seconds())) { // a slow machine has few starts a second
		t.Errorf("%d reads of the run at %d notices, want now and then one", n, i)
	}
	noisy.Store(false) // from here on only the notices of the runs reach the caller
	r.worker(eng, []workflow.Definition{long})
	if n := recv(t, got, "the result, by notice"); n != 7 {
		t.Errorf("got %d", n)
	}
}

// waited starts a run nobody works on, and a caller that waits for its result.
// Each look of the caller is news to it, so the next one follows after the gap.
// At the first look after half a second, when the gap is the longest there is, 50
// ms, grown is called, and then the caller hears no more of its own looks. It
// answers how the wait ends.
func waited(t *testing.T, r *rig, be *getCount, eng *engine.Engine, ctx context.Context, grown func(workflow.RunRef)) <-chan error {
	t.Helper()
	long := workflow.Define("long", func(ctx workflow.Ctx, _ int) (int, error) { return 7, nil })
	h, err := long.Start(r.ctx, eng, 0)
	if err != nil {
		t.Fatal(err)
	}
	done := false
	began := time.Now()
	be.read = func() {
		if done {
			return
		}
		eng.Wake()
		if done = time.Since(began) > 500*time.Millisecond; done {
			grown(h.Ref())
		}
	}
	be.id.Store(h.Ref().ID)
	ended := make(chan error, 1)
	go func() { _, err := h.Result(ctx); ended <- err }()
	return ended
}

// ending is a ctx that gets its deadline later.
type ending struct {
	context.Context
	cancel context.CancelCauseFunc
	at     atomic.Pointer[time.Time]
}

func (c *ending) Deadline() (time.Time, bool) {
	if at := c.at.Load(); at != nil {
		return *at, true
	}
	return c.Context.Deadline()
}

func (c *ending) endIn(d time.Duration) {
	at := time.Now().Add(d)
	c.at.Store(&at)
	time.AfterFunc(d, func() { c.cancel(context.DeadlineExceeded) })
}

// A result that is there some time before the caller's deadline reaches it,
// though a notice before it put off the next look to a time after that deadline.
func TestAWaitLooksOnceMoreBeforeItsDeadline(t *testing.T) {
	r := newRig(t)
	be := &getCount{Backend: r.be}
	eng := r.engineOn(be, engine.Poll(time.Hour))
	var err error
	for range 10 { // the last look comes 10 ms before the deadline, which a busy machine may miss
		inner, cancel := context.WithCancelCause(r.ctx)
		ctx := &ending{Context: inner, cancel: cancel}
		ended := waited(t, r, be, eng, ctx, func(ref workflow.RunRef) {
			ctx.endIn(30 * time.Millisecond)
			if err := eng.Cancel(r.ctx, ref); err != nil {
				t.Error(err)
			}
		})
		err = recv(t, ended, "the wait")
		cancel(nil)
		if errors.Is(err, workflow.ErrCancelled) {
			return
		}
	}
	t.Errorf("the wait ended with %v, want the run's end", err)
}

// A caller that gives up between two looks is answered at once, with no other look.
func TestAWaitEndsWithItsContext(t *testing.T) {
	r := newRig(t)
	be := &getCount{Backend: r.be}
	eng := r.engineOn(be, engine.Poll(time.Hour))
	why := errors.New("the caller left")
	var more int64
	for range 5 { // on a busy machine it may leave just as a look begins
		ctx, cancel := context.WithCancelCause(r.ctx)
		looked := make(chan struct{}, 1)
		ended := waited(t, r, be, eng, ctx, func(workflow.RunRef) { looked <- struct{}{} })
		recv(t, looked, "a look after which the next one is put off")
		cancel(why)
		at := be.gets.Load()
		if err := recv(t, ended, "the wait"); !errors.Is(err, why) {
			t.Errorf("the wait ended with %v, want why its ctx ended", err)
		}
		if more = be.gets.Load() - at; more == 0 {
			return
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
	eng := r.engineOn(be, engine.Poll(time.Hour))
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

// A Wait whose ctx ends during a read answers why ctx ended, not what the store
// says of a read that was cut off.
func TestAWaitCutOffInAReadSaysWhy(t *testing.T) {
	r := newRig(t)
	why, cut := errors.New("the caller left"), errors.New("driver: bad connection")
	ctx, leave := context.WithCancelCause(r.ctx)
	eng := r.engineOn(&hooked{Backend: r.be, get: func(context.Context, workflow.RunRef) (backend.RunRow, error) {
		leave(why)
		return backend.RunRow{}, cut
	}})
	if _, err := eng.Wait(ctx, workflow.RunRef{ID: "any"}); !errors.Is(err, why) {
		t.Errorf("Wait said %v, want %v", err, why)
	}
}
