package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// minMargin is the least time a holder keeps between its own count of the
// lease and the lease's end.
const minMargin = 5 * time.Second

// keeper renews one pass's lease about three times per lease and fences the
// pass itself: it cancels the pass when lease minus the margin has passed,
// counted on the engine's clock from the moment the last successful renewal
// was sent, without another success.
type keeper struct {
	// ctx is the pass's: cancelled by a cancel request, a lost lease, the fence, or
	// the end of the pass.
	ctx context.Context
	// base is the renewals': never cancelled, so they continue until the pass returns.
	base     context.Context
	cancel   context.CancelCauseFunc
	quit     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	isLost   atomic.Bool
	clock    clock.Clock
	slowest  time.Duration             // the slowest renewal round trip seen
	fence    atomic.Pointer[time.Time] // when the pass must have stopped: the loop moves it, the pass reads it
}

// errLeaseFenced is the cause of a pass the holder stopped itself. It is a deadline
// that passed: a store that asks why the ctx of its write ended (context.Cause) tells it
// from a host that stops, though Err is context.Canceled for both.
var errLeaseFenced = fmt.Errorf("engine: the lease could not be renewed in time: %w", context.DeadlineExceeded)

// keep starts renewing a lease claimed at sent.
func (e *Engine) keep(ctx context.Context, run workflow.RunID, lease journal.Lease, sent time.Time) *keeper {
	kctx, cancel := context.WithCancelCause(ctx)
	k := &keeper{
		ctx:    kctx,
		base:   context.WithoutCancel(ctx),
		cancel: cancel,
		quit:   make(chan struct{}),
		done:   make(chan struct{}),
		clock:  e.opt.clock,
	}
	k.setFence(sent, e.opt.lease) // before the loop runs: the pass may ask at once
	go k.loop(e, run, lease, sent)
	return k
}

// margin is the larger of five seconds and twice the slowest round trip, at
// most a third of the lease, so a holder renews before it would fence.
func (k *keeper) margin(lease time.Duration) time.Duration {
	return min(max(minMargin, 2*k.slowest), lease/3)
}

// setFence puts the fence for a lease whose last successful renewal, or claim,
// was sent at ok.
func (k *keeper) setFence(ok time.Time, lease time.Duration) time.Time {
	fence := ok.Add(lease - k.margin(lease))
	k.fence.Store(&fence)
	return fence
}

// past reports whether the fence has come, by the clock and not by whether the
// loop had its turn yet.
func (k *keeper) past() bool {
	now, fence := k.clock.Now(), *k.fence.Load()
	return over(fence.Sub(now), fence.Round(0).Sub(now.Round(0)))
}

// over reports whether a fence has come, from the time left until it by the running clock
// and by the wall clock. On some systems the first stands still while the machine is
// suspended, and the lease in the store goes on. The second can be set back. So
// either of them is enough.
func over(running, wall time.Duration) bool { return running <= 0 || wall <= 0 }

// late is past for the pass itself: it fences the pass there and then, and
// reports whether the pass has lost its lease, for this reason or another.
func (k *keeper) late() bool {
	if k.past() {
		k.lose(errLeaseFenced)
	}
	return k.lost()
}

// leasedJournal is the Journal a pass is given: the pass asks it, last before it
// calls the body or an action of the flow, whether the lease still has time
// (JudgeLease). What runs already, only the keeper's loop stops.
type leasedJournal struct {
	bounding
	k *keeper
	p *pass
}

// Put saves records. An error that says they were too big for the time is kept for
// the end of the pass, which comes after every Put.
func (j leasedJournal) Put(ctx context.Context, run journal.RunID, lease journal.Lease, recs ...journal.Record) error {
	err := j.bounding.Put(ctx, run, lease, recs...)
	if errors.Is(err, journal.ErrTooSlow) {
		call := actionSaved(recs)
		j.p.slow.Store(&slowWrite{err: err, call: call, done: call != ""})
	}
	return err
}

var _ journal.LeaseJudge = leasedJournal{}

// JudgeLease answers false, the pass's ctx cancelled, when the fence has come.
func (j leasedJournal) JudgeLease() (held bool) { return !j.k.late() }

// loop is renewals, and closes done when they are over. A panic there stops the
// pass: a lease that nobody renews must not be worked under.
func (k *keeper) loop(e *Engine, run workflow.RunID, lease journal.Lease, ok time.Time) {
	defer close(k.done)
	e.lives("lease renewal", func() { k.renewals(e, run, lease, ok) }, func() { k.lose(errLeaseFenced) })
}

// renewals renews at ok + lease/3 and, after a failed renewal, again every
// lease/12, never past the fence: a store that refuses at once is not sent a
// renewal in a tight loop.
func (k *keeper) renewals(e *Engine, run workflow.RunID, lease journal.Lease, ok time.Time) {
	d := e.opt.lease
	next := ok.Add(d / 3)
	for {
		now := e.opt.clock.Now()
		fence := k.setFence(ok, d)
		wait := min(next.Sub(now), fence.Sub(now))
		t := e.opt.clock.NewTimer(max(wait, 0))
		select {
		case <-k.quit: // only the pass's return ends the renewals: a pass that winds
			t.Stop() // down after a cancel request or a shutdown keeps its lease
			return
		case <-t.C():
		}
		if k.late() {
			return
		}
		done, renewed := k.renew(e, run, lease, d, fence, &ok)
		if done {
			return
		}
		next = ok.Add(d / 3)
		if !renewed {
			next = e.opt.clock.Now().Add(d / 12)
		}
	}
}

// renew sends one renewal, bounded by the fence: a call that hangs (a store
// cut off by the network), whether it honours its ctx or not, is given up when
// the fence comes, and the pass is fenced, so it stops before the store lets
// another worker take the run. So is one whose answer comes at the fence
// or after it, whatever it says: the pass may have found itself late already. It
// reports whether the keeper is done (the lease was lost or fenced) and whether
// the renewal succeeded.
func (k *keeper) renew(e *Engine, run workflow.RunID, lease journal.Lease, d time.Duration, fence time.Time, ok *time.Time) (done, renewed bool) {
	sent := e.opt.clock.Now()
	rctx, stop := context.WithTimeout(k.base, fence.Sub(sent))
	defer stop()
	type answer struct {
		cancel bool
		err    error
	}
	ans := make(chan answer, 1)
	late := e.opt.clock.NewTimer(fence.Sub(sent)) // before the call, whose time it must not add to its own
	defer late.Stop()
	go func() { // apart, since a call that ignores its ctx would hold up the fence
		var a answer
		a.err = guard("Renew", func() (err error) { a.cancel, err = e.be.Renew(rctx, run, lease, d); return err })
		ans <- a
	}()
	var cancel bool
	var err error
	select {
	case a := <-ans:
		cancel, err = a.cancel, a.err
	case <-late.C():
		k.lose(errLeaseFenced)
		return true, false
	}
	k.slowest = max(k.slowest, e.opt.clock.Now().Sub(sent))
	switch {
	case errors.Is(err, journal.ErrLeaseLost), errors.Is(err, workflow.ErrNotFound):
		k.lose(journal.ErrLeaseLost)
		return true, false
	case k.past(), err != nil && errors.Is(rctx.Err(), context.DeadlineExceeded):
		k.lose(errLeaseFenced) // the renewal ran into the fence
		return true, false
	case err != nil:
		e.logf(slog.LevelWarn, "lease renewal failed", "run", run, "err", err)
		return false, false
	}
	*ok = sent
	if cancel {
		k.cancel(workflow.ErrCancelled) // the pass stops; its settle ends the run cancelled
	}
	return false, true
}

// lose fences the pass: it settles nothing.
func (k *keeper) lose(cause error) {
	k.isLost.Store(true)
	k.cancel(cause)
}

// lost reports whether the pass lost its lease.
func (k *keeper) lost() bool { return k.isLost.Load() }

// stop ends the renewals; the pass's ctx stays as it is.
func (k *keeper) stop() {
	k.stopOnce.Do(func() { close(k.quit) })
	<-k.done
}

// errPassOver is the cause of the ctx of a pass that ended.
var errPassOver = errors.New("engine: the pass is over")

// end is stop, and frees the pass's ctx: until it is cancelled, the ctx of the
// worker holds on to it.
func (k *keeper) end() {
	k.stop()
	k.cancel(errPassOver)
}

// livePolls is how many polls a worker may be silent and still count as running.
const livePolls = 3

// liveWithin is LiveWithin, or a few polls when that is longer: an idle worker
// gives a sign of life only when it polls, and one poll may be late.
func (w *Worker) liveWithin() time.Duration {
	return max(w.opt.liveWithin, livePolls*w.e.opt.poll)
}

// beat records in a backend that lists nodes (CapNodes) that this worker runs
// and what it serves, after a claim of the loop and at most once per quarter of
// LiveWithin. A failure is logged and tried again when the next is due. It never
// stops a worker, and Idle does not count it as a failed step.
func (w *Worker) beat(ctx context.Context) {
	nk, err := backend.As[backend.NodeKeeper](w.e.be, backend.CapNodes)
	if err != nil {
		return
	}
	now := w.e.opt.clock.Now()
	if !w.beaten.IsZero() && now.Sub(w.beaten) < w.liveWithin()/4 {
		return
	}
	w.beaten = now
	n := backend.NodeInfo{Node: w.node, Bodies: map[string][]backend.ServedVersion{}}
	for name, f := range w.served() {
		n.Bodies[name] = f.Versions
	}
	err = w.e.backend(ctx, "Heartbeat", func(ctx context.Context) error { return nk.Heartbeat(ctx, n) })
	if err != nil && ctx.Err() == nil {
		w.e.logf(slog.LevelWarn, "heartbeat failed", "node", w.node, "err", err)
	}
}

// leaveWithin bounds how long a clean stop waits for a claim that is on its way, and then
// for a backend that is down or a notifier that does not return.
const leaveWithin = 5 * time.Second

// leave ends the worker's use of the backend, once its passes ended: it takes the worker
// off the list of the living, and waits for silent: the last worker of the engine waits
// until the notifier has returned. Start returns next. When all have, the app may close the
// database.
func (w *Worker) leave(ctx context.Context, silent <-chan struct{}) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaveWithin)
	defer cancel()
	w.unlist(ctx)
	select {
	case <-silent: // also when the time is up too
		return
	default:
	}
	select {
	case <-silent:
	case <-ctx.Done():
		w.e.logf(slog.LevelWarn, "the backend's notifier has not returned; Start does not wait for it any longer", "node", w.node)
	}
}

// unlist takes a worker that stopped cleanly off the backend's list, so it holds no
// flow's version back. When that fails its time leaves the window by itself.
func (w *Worker) unlist(ctx context.Context) {
	nk, err := backend.As[backend.NodeKeeper](w.e.be, backend.CapNodes)
	if err != nil {
		return
	}
	err = w.e.backend(ctx, "Leave", func(ctx context.Context) error { return nk.Leave(ctx, w.node) })
	if err != nil {
		w.e.logf(slog.LevelWarn, "a stopped worker stays listed until its last sign of life is old", "node", w.node, "err", err)
	}
}
