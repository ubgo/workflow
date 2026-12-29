package workflow

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow/journal"
)

// GoOption is an option of Go. It has no member yet.
type GoOption interface{ goOpt() }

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
func Go[T any](ctx Ctx, fn func(ctx Ctx) (T, error), opts ...GoOption) *Future[T] {
	u := &Future[T]{done: make(chan struct{})}
	fail := func(err error) *Future[T] {
		u.err, u.ended = err, true
		close(u.done)
		return u
	}
	if sc, ok := scopeIn(ctx); ok {
		sc.tell()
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
	sc.owner = p.own()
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

// start runs a branch: at once, or held back until runBranches when a test
// forces branches to run one at a time.
func (p *pass) start(run func(), done <-chan struct{}) {
	if p.req.Branches == journal.BranchesTogether {
		go run()
		return
	}
	p.mu.Lock()
	p.queue = append(p.queue, func() {
		go run()
		select { // one at a time, unless it waits for another branch through plain Go
		case <-done:
		case <-p.faulted:
		case <-time.After(p.grace):
		}
	})
	p.mu.Unlock()
}

// runBranches runs the branches held back, each to its end, in the forced
// order. It is called where the body waits for them.
func (p *pass) runBranches() {
	p.mu.Lock()
	queue := p.queue
	p.queue = nil
	p.mu.Unlock()
	if p.req.Branches == journal.BranchesReverse {
		slices.Reverse(queue)
	}
	for _, run := range queue {
		run()
	}
}
