package workflow

import (
	"bytes"
	"fmt"
	"runtime"
	"slices"
	"strconv"
	"time"

	"github.com/ubgo/workflow/journal"
)

// awaitRecords holds a new call (p.mu held) until the pass's other goroutines
// reached every saved record. False: the caller unwinds instead, since the run
// stops as changed, is stopping, or was cancelled.
func (p *pass) awaitRecords(key string) bool {
	p.active--
	p.waiters++
	if p.waitKey == "" {
		p.waitKey = key
	}
	p.checkIdle()
	if p.waiters == 1 {
		go p.watchStall()
	}
	for !p.history.isAllReached() && p.fault.Load() == nil && p.base.Err() == nil {
		p.cond.Wait()
	}
	p.waiters--
	p.active++
	return p.history.isAllReached() && p.fault.Load() == nil && p.base.Err() == nil
}

// checkIdle (p.mu held) stops the run as changed when a new call waits and no
// goroutine of the pass is left that could reach the records it waits for.
func (p *pass) checkIdle() {
	if p.waiters > 0 && p.active == 0 && !p.history.isAllReached() {
		p.setFaultLocked(p.history.unreachedError("new call " + p.waitKey + " while"))
	}
}

// watchStall stops the run as changed when a new call waits, no call is in
// flight and no goroutine made or finished one for the grace: a branch blocked
// on plain Go can then never reach its records, and the run would hold its
// lease for ever.
func (p *pass) watchStall() {
	tick := time.NewTicker(max(p.grace/20, time.Millisecond))
	defer tick.Stop()
	for range tick.C {
		p.mu.Lock()
		over := p.waiters == 0 || p.fault.Load() != nil || p.closed.Load()
		if !over && p.inflight.Load() == 0 && time.Since(p.moved) >= p.grace {
			// A branch that only computes looks the same as one that is stuck, and
			// then the code did not change (design 4.8): name that cause too.
			p.setFaultLocked(fmt.Errorf("%w; when the code did not change, a Go branch computed for longer than the grace: raise the grace and run it again, and for later runs put the long computation inside a Run, in a new version",
				p.history.unreachedError("new call "+p.waitKey+" waited "+p.grace.String()+" while no call ran and")))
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
	p.inflight.Add(1)
	release = func() { p.inflight.Add(-1) }
	if ie := p.interrupted(); ie != nil || p.fault.Load() != nil {
		release()
		return nil, p.halt(ie)
	}
	return release, nil
}

// waitParked waits for the branches of a body that parked. A branch may be
// blocked on the body through plain Go, and then never ends in this pass; so
// once no call has run for the grace, the branches left are abandoned. Their
// finished calls are saved, and the next pass runs them again over those.
func (p *pass) waitParked(branches <-chan struct{}) {
	tick := time.NewTicker(max(p.grace/50, time.Millisecond))
	defer tick.Stop()
	idle := time.Now()
	for {
		select {
		case <-branches:
			return
		case <-p.faulted:
			p.waitOrGrace(branches)
			return
		case <-p.base.Done():
			p.waitOrGrace(branches)
			return
		case <-tick.C:
		}
		p.mu.Lock()
		if p.inflight.Load() > 0 || p.moved.After(idle) {
			idle = time.Now()
		}
		if time.Since(idle) >= p.grace {
			p.abandoned = true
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
func (p *pass) waitOrGrace(done <-chan struct{}) {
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
		for p.inflight.Load() > 0 {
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
func (p *pass) registerGoroutine() int64 {
	g := goroutineID()
	p.mu.Lock()
	p.owners[g] = true
	p.mu.Unlock()
	return g
}
