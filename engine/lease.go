package engine

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// minMargin is the least time a holder keeps between its own count of the
// lease and the lease's end (6.5).
const minMargin = 5 * time.Second

// keeper renews one pass's lease about three times per lease and fences the
// pass itself: it cancels the pass when lease minus the margin has passed,
// counted on the engine's clock from the moment the last successful renewal
// was sent, without another success.
type keeper struct {
	ctx      context.Context // the pass's ctx: cancelled by a cancel request, a lost lease or the fence
	base     context.Context // the renewals' ctx: never cancelled, so renewals go on until the pass returns
	cancel   context.CancelCauseFunc
	quit     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	isLost   atomic.Bool
	slowest  time.Duration // the slowest renewal round trip seen
	fence    time.Time     // when the pass must have stopped; read once done is closed
}

// errLeaseFenced is the cause of a pass the holder stopped itself.
var errLeaseFenced = errors.New("engine: the lease could not be renewed in time")

// keep starts renewing a lease claimed at sent.
func (e *Engine) keep(ctx context.Context, run workflow.RunID, lease journal.Lease, sent time.Time) *keeper {
	kctx, cancel := context.WithCancelCause(ctx)
	k := &keeper{ctx: kctx, base: context.WithoutCancel(ctx), cancel: cancel, quit: make(chan struct{}), done: make(chan struct{})}
	go k.loop(e, run, lease, sent)
	return k
}

// margin is the larger of five seconds and twice the slowest round trip, at
// most a third of the lease, so a holder renews before it would fence.
func (k *keeper) margin(lease time.Duration) time.Duration {
	return min(max(minMargin, 2*k.slowest), lease/3)
}

// loop renews at ok + lease/3 and, after a failed renewal, again every
// lease/12, never past the fence: a store that refuses at once is not sent a
// renewal in a tight loop.
func (k *keeper) loop(e *Engine, run workflow.RunID, lease journal.Lease, ok time.Time) {
	defer close(k.done)
	defer e.recovered("lease renewal", func() { k.lose(errLeaseFenced) }) // fail closed: stop the pass
	d := e.opt.lease
	next := ok.Add(d / 3)
	for {
		now := e.opt.clock.Now()
		fence := ok.Add(d - k.margin(d))
		k.fence = fence
		wait := min(next.Sub(now), fence.Sub(now))
		t := e.opt.clock.NewTimer(max(wait, 0))
		select {
		case <-k.quit: // only the pass's return ends the renewals: a pass that winds
			t.Stop() // down after a cancel request or a shutdown keeps its lease
			return
		case <-t.C():
		}
		if !e.opt.clock.Now().Before(fence) {
			k.lose(errLeaseFenced)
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
// another worker take the run (6.5). It reports whether the keeper is done (the lease was lost or
// fenced) and whether the renewal succeeded.
func (k *keeper) renew(e *Engine, run workflow.RunID, lease journal.Lease, d time.Duration, fence time.Time, ok *time.Time) (done, renewed bool) {
	sent := e.opt.clock.Now()
	rctx, stop := context.WithTimeout(k.base, fence.Sub(sent))
	defer stop()
	type answer struct {
		cancel bool
		err    error
	}
	ans := make(chan answer, 1)
	go func() { // apart, since a call that ignores its ctx would hold up the fence
		var a answer
		a.err = guard("Renew", func() (err error) { a.cancel, err = e.be.Renew(rctx, run, lease, d); return err })
		ans <- a
	}()
	late := e.opt.clock.NewTimer(fence.Sub(sent))
	defer late.Stop()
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
	case err != nil && (errors.Is(rctx.Err(), context.DeadlineExceeded) || !e.opt.clock.Now().Before(fence)):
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
