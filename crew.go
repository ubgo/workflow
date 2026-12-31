package workflow

import (
	"bytes"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow/journal"
)

// crew is the goroutines of a pass: the body's and its Go branches', which of them
// can still reach a saved record, how many calls run now, and every wait for
// them. It asks the pass (p) whether it is stopping and what its history still
// lacks, and stops it as changed when a new call can never go on.
//
// The pass's lock (pass.mu) guards every field but the two that count by
// themselves, inflight and branches. A method that says so is called with it
// held; every other one takes it, but for waitOrGrace, which reads no such field.
type crew struct {
	p        *pass
	inflight atomic.Int32   // calls running now
	branches sync.WaitGroup // branches started and not over

	cond      *sync.Cond     // on the pass's lock; told when the last record is reached, a goroutine parks, the host cancels or the pass stops
	owners    map[int64]bool // goroutines the pass started
	active    int            // of those, the ones that can still reach a record
	waiters   int            // new calls waiting for records
	waitKey   string         // the key of the first new call that waited
	moved     time.Time      // when a goroutine last made or finished a call
	abandoned bool           // branches were left blocked on plain Go after the body parked
	queue     []func()       // branches held back, when they run one at a time
}

// newCrew is the crew of a pass whose body is about to start: its goroutine
// counts from here on.
func newCrew(p *pass) crew {
	return crew{p: p, cond: sync.NewCond(&p.mu), owners: map[int64]bool{}, active: 1, moved: time.Now()}
}

// leave (p.mu held) says that one goroutine can reach no record from now on,
// since it ends or waits for a branch, and that resumed others can again.
func (c *crew) leave(resumed int) {
	c.active += resumed - 1
	c.checkIdle()
}

// awaitRecords holds a new call (p.mu held) until the pass's other goroutines
// reached every saved record. False: the caller unwinds instead, since the run
// stops as changed, is stopping, or was cancelled.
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
	for !p.history.isAllReached() && p.fault.Load() == nil && p.base.Err() == nil {
		c.cond.Wait()
	}
	c.waiters--
	c.active++
	return p.history.isAllReached() && p.fault.Load() == nil && p.base.Err() == nil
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
// flight and no goroutine made or finished one for the grace: a branch blocked
// on plain Go can then never reach its records, and the run would hold its
// lease for ever.
func (c *crew) watchStall() {
	p := c.p
	tick := time.NewTicker(max(p.grace/20, time.Millisecond))
	defer tick.Stop()
	for range tick.C {
		p.mu.Lock()
		over := c.waiters == 0 || p.fault.Load() != nil || p.closed.Load()
		if !over && c.inflight.Load() == 0 && time.Since(c.moved) >= p.grace {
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
// calls it counts, so a call is counted before anybody hears of it.
func (p *pass) enterCall() (release func(), err error) {
	p.crew.inflight.Add(1)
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
	c.inflight.Add(-1)
	c.p.mu.Lock()
	c.moved = time.Now()
	c.p.mu.Unlock()
}

// waitParked waits for the branches of a body that parked. A branch may be
// blocked on the body through plain Go, and then never ends in this pass; so
// once no call has run for the grace, the branches left are abandoned. Their
// finished calls are saved, and the next pass runs them again over those.
func (c *crew) waitParked(settled <-chan struct{}) {
	p := c.p
	tick := time.NewTicker(max(p.grace/50, time.Millisecond))
	defer tick.Stop()
	idle := time.Now()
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
		if c.inflight.Load() > 0 || c.moved.After(idle) {
			idle = time.Now()
		}
		if time.Since(idle) >= p.grace {
			c.abandoned = true
			p.mu.Unlock()
			return
		}
		p.mu.Unlock()
	}
}

// waitOrGrace waits for done. After a fault it waits up to the grace and
// abandons what is left. A pass that was cancelled, or that gives its run back,
// first waits for its calls in flight, however long they take: until they
// return, nobody else may make them.
func (c *crew) waitOrGrace(done <-chan struct{}) {
	p := c.p
	select {
	case <-done:
		return
	case <-p.faulted:
	case <-p.base.Done():
	}
	f := p.fault.Load()
	if p.base.Err() != nil || f != nil && classifyFault(*f).waits {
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
