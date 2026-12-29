package workflow

import (
	"bytes"
	"runtime"
	"strconv"

	"github.com/ubgo/workflow/internal/seal"
)

// gid is the id of the calling goroutine, read from the first line of its
// stack ("goroutine 7 [running]:"). The format is stable since Go 1.0 and not
// promised, so nothing is decided on it but misuse: which goroutines the pass
// may unwind, and, where the host asks for the check, whether a call comes
// from one the pass started.
func gid() int64 {
	var b [64]byte
	n := runtime.Stack(b[:], false)
	f := bytes.Fields(b[:n])
	if len(f) < 2 {
		return 0
	}
	id, _ := strconv.ParseInt(string(f[1]), 10, 64)
	return id
}

// own records that the pass started the calling goroutine, and returns it.
func (p *pass) own() int64 {
	g := gid()
	p.mu.Lock()
	p.owners[g] = true
	p.mu.Unlock()
	return g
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
	g := gid()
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
	if !sc.p.req.CheckGoroutines || sc.owner == gid() {
		return nil
	}
	sc.tell()
	return sc.p.halt(errGoroutine)
}

// tell tells a test's probe of a saved call from a goroutine that is not the
// scope's own, whatever else the call is answered: a stray call may come when
// the run is parking or over.
func (sc *scope) tell() {
	probe := seal.ProbeOf(sc.p.base)
	if probe != nil && probe.Goroutine != nil && sc.p.req.CheckGoroutines && sc.owner != gid() {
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
