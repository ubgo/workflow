package workflow

import (
	"errors"
	"fmt"
	"runtime"
	"time"

	"github.com/ubgo/workflow/internal/seal"
)

// Future is a branch started with Go.
type Future[T any] struct {
	p       *pass
	done    chan struct{}
	ended   bool // done is closed or about to be (p.mu held)
	getters int  // goroutines blocked in Get (p.mu held)
	unwound bool // the branch parked or stopped: it has no result in this pass
	v       T
	err     error
}

// Go runs fn beside the rest of the flow, in a goroutine the pass starts, with
// a Ctx of its own. A branch runs actions only: Do, Run and Event. A call that
// waits is refused there with ErrMisuse, so a branch never holds its siblings;
// work that waits is a child run. A retry backoff unwinds its own branch only.
// An id used inside a branch is unique in the generation. Go saves no record
// of its own: the calls inside it are the history.
func Go[T any](ctx Ctx, fn func(ctx Ctx) (T, error)) *Future[T] {
	u := &Future[T]{done: make(chan struct{})}
	fail := func(err error) *Future[T] {
		u.err, u.ended = err, true
		close(u.done)
		return u
	}
	if sc, ok := scopeIn(ctx); ok {
		sc.reportStrayCall()
	}
	sc, err := scopeOf(ctx)
	if err != nil {
		return fail(err)
	}
	p := sc.p
	switch {
	case p.fault.Load() != nil || p.unwinding(sc):
		return fail(p.halt(nil))
	case sc.branch:
		return fail(p.halt(fmt.Errorf("%w: Go inside a Go branch", ErrMisuse)))
	}
	if err := sc.checkGoroutine(); err != nil {
		return fail(err)
	}
	if err := sc.checkBusy(); err != nil {
		return fail(err)
	}
	if err := p.becomeFlow("Go"); err != nil {
		return fail(err)
	}
	u.p = p
	child := newScope(p, ctx, true)
	p.branches.Add(1)
	p.mu.Lock()
	p.active++
	p.mu.Unlock()
	p.start(func() { u.run(flowCtx{Context: ctx, sc: child}, child, fn) }, u.done)
	return u
}

// run is the branch's goroutine.
func (u *Future[T]) run(ctx Ctx, sc *scope, fn func(Ctx) (T, error)) {
	p := u.p
	returned := false
	defer func() {
		p.mu.Lock()
		u.unwound, u.ended = !returned, true
		p.active += u.getters - 1 // whoever waits in Get goes on; this goroutine ends
		u.getters = 0
		p.moved = time.Now()
		p.checkIdle()
		p.mu.Unlock()
		close(u.done)
		p.branches.Done()
	}()
	sc.owner = p.registerGoroutine()
	defer func() {
		p.mu.Lock()
		own := !returned && !sc.down
		p.mu.Unlock()
		if v := recover(); v != nil { // it fails the run, as one in the body does, whatever the body makes of this branch
			returned = false
			p.setFault(panicError("in a Go branch", v))
		} else if own {
			p.setFault(errors.New("workflow: a Go branch ended its own goroutine"))
		}
	}()
	u.v, u.err = fn(ctx)
	returned = true
}

// Get waits for the branch. If the branch parked or the pass is stopping, Get
// unwinds the caller too, and a later pass goes on from the saved calls.
func (u *Future[T]) Get(ctx Ctx) (T, error) {
	var zero T
	sc, err := scopeOf(ctx)
	if err != nil {
		return zero, err
	}
	if err := sc.checkGoroutine(); err != nil {
		return zero, err
	}
	if err := sc.checkBusy(); err != nil {
		return zero, err
	}
	if p := u.p; p != nil {
		p.runBranches()
		p.mu.Lock()
		if !u.ended { // the caller can reach no record while it waits
			u.getters++
			p.active--
			p.checkIdle()
		}
		p.mu.Unlock()
	}
	<-u.done
	if u.unwound {
		p := sc.p
		p.mu.Lock()
		sc.down = true // it unwinds with the branch: a saved call in a defer must not run
		p.mu.Unlock()
		return zero, p.halt(nil)
	}
	return u.v, u.err
}

// halt stops the caller: after a fault (err set), or because it parked or the
// pass is stopping (nil). A goroutine the pass started unwinds and never
// returns to author code. Any other goroutine gets the error back instead,
// since ending an author's goroutine could leave the body waiting on it for
// ever.
func (p *pass) halt(err error) error {
	if err != nil {
		p.setFault(err)
	}
	g := goroutineID()
	p.mu.Lock()
	owned := p.owners[g]
	p.mu.Unlock()
	if owned {
		runtime.Goexit()
	}
	if err != nil {
		return err
	}
	if f := p.fault.Load(); f != nil {
		return *f
	}
	return errParked
}

// checkGoroutine refuses a call from a goroutine that is not the scope's own.
// It costs microseconds per call, so a host turns it on (tests always do).
func (sc *scope) checkGoroutine() error {
	if !sc.p.req.CheckGoroutines || sc.owner == goroutineID() {
		return nil
	}
	sc.reportStrayCall()
	return sc.p.halt(errGoroutine)
}

// reportStrayCall tells a test's probe of a saved call from a goroutine that is not the
// scope's own, whatever else the call is answered: a stray call may come when
// the run is parking or over.
func (sc *scope) reportStrayCall() {
	probe := seal.ProbeOf(sc.p.base)
	if probe != nil && probe.Goroutine != nil && sc.p.req.CheckGoroutines && sc.owner != goroutineID() {
		probe.Goroutine()
	}
}

// checkBusy refuses a call while another call of the same scope runs.
func (sc *scope) checkBusy() error {
	if sc.busy.Load() == 0 {
		return nil
	}
	return sc.p.halt(errNested)
}
