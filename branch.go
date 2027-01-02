package workflow

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// Future is a branch started with Go. Only Go makes one: Get of a zero Future waits for
// ever.
type Future[T any] struct {
	p       *pass
	done    chan struct{}
	ended   bool // done is closed or about to be (p.mu held)
	getters int  // goroutines blocked in Get (p.mu held)
	unwound bool // the branch parked or stopped: it has no result in this pass
	got     bool // Get was asked for the result (p.mu held)
	v       T
	err     error
}

// Go runs fn beside the rest of the flow, in a goroutine the pass starts, with a Ctx of
// its own. A branch runs actions only: Do, Run and Event. A call that waits is refused
// there with ErrMisuse, so a branch never holds its siblings; work that waits is a child
// run. A retry backoff unwinds its own branch only. An id used inside a branch is unique
// in the generation: a second call with it fails the run with ErrMisuse. Go saves no
// record of its own: the calls inside it are the history.
//
// Call Get on every Future. The run waits for its branches, but an error that no
// Get returned changes nothing: the run ends as the body says, done for example,
// although a call in the branch failed. An engine logs a warning then.
//
// A branch must come to its end on every way out of the body, also when a call before failed or
// the body panicked. One that waits for the body through plain Go, such as on a channel that the
// body did not close, holds the run for ever, and the error of the body is not saved: an engine
// logs a warning after the grace, and again later. So close such a channel in a defer. A run that
// stands so is freed by a cancel.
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
	p.crew.start(func() { u.run(flowCtx{Context: ctx, sc: child}, child, fn) }, u.done)
	return u
}

// run is the branch's goroutine.
func (u *Future[T]) run(ctx Ctx, sc *scope, fn func(Ctx) (T, error)) {
	p := u.p
	returned := false
	defer func() {
		p.mu.Lock()
		u.unwound, u.ended = !returned, true
		p.crew.move()
		p.crew.leave(u.getters) // whoever waits in Get goes on; this goroutine ends
		u.getters = 0
		p.mu.Unlock()
		close(u.done)
		p.crew.branches.Done()
	}()
	sc.owner = p.crew.registerGoroutine()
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
	if u.err != nil {
		p.mu.Lock()
		p.crew.failed = append(p.crew.failed, branchError{u.err, &u.got})
		p.mu.Unlock()
	}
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
		p.crew.runBranches()
		p.mu.Lock()
		u.got = true
		if !u.ended { // the caller can reach no record while it waits
			u.getters++
			p.crew.leave(0)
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
	if p.crew.isOwn(goroutineID()) {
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

// crew is the goroutines of a pass: the body's and its Go branches', which of them
// can still reach a saved record, how many calls run now, and every wait for
// them. It asks the pass (p) whether it is stopping and what its history still
// lacks, and stops it as changed when a new call can never go on.
//
// The pass's lock (pass.mu) guards every field but those that count by
// themselves: inflight, hostWork, moved and branches. A method that says so is called with it
// held; every other one takes it, but for waitOrGrace, which reads no such field.
type crew struct {
	p        *pass
	inflight atomic.Int32   // calls running now
	hostWork atomic.Int32   // pieces of host code running now: the codec, the journal, the clock and the others of hook.go
	moved    atomic.Int64   // when a goroutine last made or finished a call, or host code answered: nanoseconds after begun
	begun    time.Time      // when the crew was made; never changes
	branches sync.WaitGroup // branches started and not over

	cond      *sync.Cond     // on the pass's lock; told when the last record is reached, a goroutine parks, the host cancels or the pass stops
	owners    map[int64]bool // goroutines the pass started
	active    int            // of those, the ones that can still reach a record
	waiters   int            // new calls waiting for records
	waitKey   string         // the key of the first new call that waited
	abandoned bool           // branches were left blocked on plain Go after the body parked
	// leftAfter is the grace, when the body or a branch outlasted it after a fault, a stop or the park of the body.
	// Only the goroutine that runs the pass reads and writes it.
	leftAfter time.Duration
	queue     []func()      // branches held back, when they run one at a time
	failed    []branchError // the branches that returned an error
}

// branchError is the error a branch returned, and whether Get was asked for it.
type branchError struct {
	err error
	got *bool
}

// unread (p.mu held) is the errors of branches that no Get was asked for, as
// they are saved.
func (c *crew) unread() []*journal.SavedError {
	var out []*journal.SavedError
	for _, b := range c.failed {
		if *b.got {
			continue
		}
		saved, _ := c.p.saveAny(b.err, "in the error of a Go branch")
		out = append(out, saved)
	}
	return out
}

// newCrew is the crew of a pass whose body is about to start: its goroutine
// counts from here on.
func newCrew(p *pass) crew {
	return crew{p: p, cond: sync.NewCond(&p.mu), owners: map[int64]bool{}, active: 1, begun: time.Now()}
}

// move says that the pass just got on: the grace of a stall counts from now.
func (c *crew) move() { c.moved.Store(int64(time.Since(c.begun))) }

// enterHost counts a piece of host code as at work, until the function it returns is called. It
// takes no lock, for host code also runs under the pass's own.
func (c *crew) enterHost() (leave func()) {
	c.hostWork.Add(1)
	return func() {
		c.move() // before the count goes down, so nobody sees neither
		c.hostWork.Add(-1)
	}
}

// isIdle reports whether the pass stood still for the grace, counted from since at the earliest: no
// call and no host code runs, and nothing moved meanwhile. A codec that takes long is at work, not stuck.
func (c *crew) isIdle(since time.Time) bool {
	if c.inflight.Load() > 0 || c.hostWork.Load() > 0 { // read before moved, which is set first
		return false
	}
	last := c.begun.Add(time.Duration(c.moved.Load()))
	if last.Before(since) {
		last = since
	}
	return time.Since(last) >= c.p.grace
}

// leave (p.mu held) says that one goroutine can reach no record from now on,
// since it ends or waits for a branch, and that resumed others can again.
func (c *crew) leave(resumed int) {
	c.active += resumed - 1
	c.checkIdle()
}

// awaitRecords holds a new call (p.mu held) until the pass's other goroutines
// reached every saved record. False: the caller unwinds instead, since the run
// stops as changed, is stopping or was cancelled, or the pass gave the caller up.
func (c *crew) awaitRecords(key string) bool {
	p := c.p
	c.active--
	c.waiters++
	if c.waitKey == "" {
		c.waitKey = key
	}
	c.checkIdle()
	if c.waiters == 1 {
		go c.watchStall()
	}
	stops := func() bool { return p.fault.Load() != nil || p.base.Err() != nil || p.closed.Load() }
	for !p.history.isAllReached() && !stops() {
		c.cond.Wait()
	}
	c.waiters--
	c.active++
	return p.history.isAllReached() && !stops()
}

// checkIdle (p.mu held) stops the run as changed when a new call waits and no
// goroutine of the pass is left that could reach the records it waits for.
func (c *crew) checkIdle() {
	p := c.p
	if c.waiters > 0 && c.active == 0 && !p.history.isAllReached() {
		p.setFaultLocked(p.history.unreachedError("new call " + c.waitKey + " while"))
	}
}

// watchStall stops the run as changed when a new call waits, no call is in
// flight, no host code is at work and nothing moved for the grace: a branch blocked
// on plain Go can then never reach its records, and the run would hold its
// lease for ever.
func (c *crew) watchStall() {
	p := c.p
	tick := time.NewTicker(max(p.grace/20, time.Millisecond))
	defer tick.Stop()
	for range tick.C {
		p.mu.Lock()
		over := c.waiters == 0 || p.fault.Load() != nil || p.closed.Load()
		if !over && c.isIdle(c.begun) {
			// A branch that only computes looks the same as one that is stuck, and
			// then the code did not change: name that cause too.
			p.setFaultLocked(fmt.Errorf("%w; when the code did not change, a Go branch computed for longer than the grace: raise the grace and run it again, and for later runs put the long computation inside a Run, in a new version",
				p.history.unreachedError("new call "+c.waitKey+" waited "+p.grace.String()+" while no call ran and")))
			over = true
		}
		p.mu.Unlock()
		if over {
			return
		}
	}
}

// enterCall counts a call as in flight, until release, and then asks whether the
// pass still goes on: one that was stopped, or gives its run back, waits for the
// calls it counts, so a call is counted before anybody hears of it. A branch that the
// pass has given up makes no call any more.
func (p *pass) enterCall() (release func(), err error) {
	p.mu.Lock()
	closed := p.closed.Load()
	if !closed {
		p.crew.inflight.Add(1)
	}
	p.mu.Unlock()
	if closed {
		return nil, p.halt(journal.ErrLeaseLost)
	}
	release = func() { p.crew.inflight.Add(-1) }
	if ie := p.interrupted(); ie != nil || p.fault.Load() != nil {
		release()
		return nil, p.halt(ie)
	}
	return release, nil
}

// endCall says that a call counted in inflight is over, for whoever waits for
// the last one and for the bound on a stall.
func (c *crew) endCall() {
	c.move() // before the count goes down, so nobody sees neither
	c.inflight.Add(-1)
}

// waitParked waits for the branches of a body that parked. A branch may be blocked on the
// body through plain Go, and then never ends in this pass; so once no call and no host code
// has run for the grace, the branches left are abandoned. Their finished calls are saved, and
// the next pass runs them again over those; ending.comesBack says when that is. The pass
// closes in the same hold of p.mu in which it sees that no call runs, so a branch that wakes
// in that instant begins none beside the next pass.
func (c *crew) waitParked(settled <-chan struct{}) {
	p := c.p
	tick := time.NewTicker(max(p.grace/50, time.Millisecond))
	defer tick.Stop()
	parked := time.Now()
	for {
		select {
		case <-settled:
			return
		case <-p.faulted:
			c.waitOrGrace(settled)
			return
		case <-p.base.Done():
			c.waitOrGrace(settled)
			return
		case <-tick.C:
		}
		p.mu.Lock()
		if c.isIdle(parked) {
			c.abandoned, c.leftAfter = true, p.grace
			p.closeLocked()
			p.mu.Unlock()
			return
		}
		p.mu.Unlock()
	}
}

// waitLeft waits for the branches of a body that is over, with its error, if any. A branch that
// is blocked for ever, such as on a channel that the body feeds, looks the same as one that
// computes for long, which must not be cut, so nothing ends the wait but a fault or a cancel. Once
// nothing moved for the grace the host is told, and again each time that the wait has doubled,
// or after an hour more.
func (c *crew) waitLeft(settled <-chan struct{}, err error) {
	p := c.p
	tick := time.NewTicker(max(p.grace/50, time.Millisecond))
	defer tick.Stop()
	left, next := time.Now(), p.grace
	for p.req.StandsStill != nil {
		select {
		case <-settled:
			return
		case <-p.faulted:
			c.waitOrGrace(settled)
			return
		case <-p.base.Done():
			c.waitOrGrace(settled)
			return
		case <-tick.C:
		}
		if over := time.Since(left); over >= next && c.isIdle(left) {
			saved, _ := p.saveAny(err, "in the flow's error")
			p.req.StandsStill(over, saved)
			next = over + min(over, time.Hour)
		}
	}
	c.waitOrGrace(settled)
}

// waitOrGrace waits for done. After a fault it first waits for the calls in flight, however
// long they take, and then up to the grace for the rest, which it abandons. Until a call
// returns nobody may make it again or give it back, and a run that failed or changed can be
// resumed, reset or compensated by its parent at once. So an action with no Timeout that never
// returns, such as one that waits for the branch that broke, holds its run until the run's own
// Timeout or a cancel ends the call's ctx. Only a pass whose own record was refused, since
// another worker has the run, does not wait for them on its own account: others may make them
// already. ErrLeaseLost alone does not say that: a child that another process holds has it too,
// and a take of a signal that was withdrawn.
func (c *crew) waitOrGrace(done <-chan struct{}) {
	p := c.p
	select {
	case <-done:
		return
	case <-p.faulted:
	case <-p.base.Done():
	}
	if p.base.Err() != nil || !p.isLost.Load() {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for c.inflight.Load() > 0 {
			select {
			case <-done:
				return
			case <-tick.C:
			}
		}
	}
	select {
	case <-done:
	case <-time.After(p.grace):
		c.leftAfter = p.grace
	}
}

// start counts a branch and runs it in a goroutine of its own: at once, or held
// back until runBranches when a test forces branches to run one at a time. The
// last thing run does is branches.Done.
func (c *crew) start(run func(), done <-chan struct{}) {
	p := c.p
	c.branches.Add(1)
	p.mu.Lock()
	c.active++
	p.mu.Unlock()
	if p.req.Branches == journal.BranchesTogether {
		go run()
		return
	}
	p.mu.Lock()
	c.queue = append(c.queue, func() {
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
func (c *crew) runBranches() {
	p := c.p
	p.mu.Lock()
	queue := c.queue
	c.queue = nil
	p.mu.Unlock()
	if p.req.Branches == journal.BranchesReverse {
		slices.Reverse(queue)
	}
	for _, run := range queue {
		run()
	}
}

// goroutineID is the id of the calling goroutine, read from the first line of its
// stack ("goroutine 7 [running]:"). The format is stable since Go 1.0 and not
// promised, so nothing is decided on it but misuse: which goroutines the pass
// may unwind, and, where the host asks for the check, whether a call comes
// from one the pass started.
func goroutineID() int64 {
	var b [64]byte
	n := runtime.Stack(b[:], false)
	f := bytes.Fields(b[:n])
	if len(f) < 2 {
		return 0
	}
	id, _ := strconv.ParseInt(string(f[1]), 10, 64)
	return id
}

// registerGoroutine records that the pass started the calling goroutine, and returns it.
func (c *crew) registerGoroutine() int64 {
	g := goroutineID()
	c.p.mu.Lock()
	c.owners[g] = true
	c.p.mu.Unlock()
	return g
}

// isOwn reports whether the pass started goroutine g, so it may unwind it.
func (c *crew) isOwn(g int64) bool {
	c.p.mu.Lock()
	defer c.p.mu.Unlock()
	return c.owners[g]
}
