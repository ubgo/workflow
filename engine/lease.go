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
	ctx      context.Context
	cancel   context.CancelCauseFunc
	quit     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	isLost   atomic.Bool
	slowest  time.Duration // the slowest renewal round trip seen
}

// errLeaseFenced is the cause of a pass the holder stopped itself.
var errLeaseFenced = errors.New("engine: the lease could not be renewed in time")

// keep starts renewing a lease claimed at sent.
func (e *Engine) keep(ctx context.Context, run workflow.RunID, lease journal.Lease, sent time.Time) *keeper {
	kctx, cancel := context.WithCancelCause(ctx)
	k := &keeper{ctx: kctx, cancel: cancel, quit: make(chan struct{}), done: make(chan struct{})}
	go k.loop(e, run, lease, sent)
	return k
}

// margin is the larger of five seconds and twice the slowest round trip, at
// most a third of the lease, so a holder renews before it would fence.
func (k *keeper) margin(lease time.Duration) time.Duration {
	return min(max(minMargin, 2*k.slowest), lease/3)
}

func (k *keeper) loop(e *Engine, run workflow.RunID, lease journal.Lease, ok time.Time) {
	defer close(k.done)
	d := e.opt.lease
	for {
		now := e.opt.clock.Now()
		fence := ok.Add(d - k.margin(d))
		wait := min(d/3-now.Sub(ok), fence.Sub(now))
		t := e.opt.clock.NewTimer(max(wait, 0))
		select {
		case <-k.quit:
			t.Stop()
			return
		case <-k.ctx.Done():
			t.Stop()
			return
		case <-t.C():
		}
		if !e.opt.clock.Now().Before(fence) {
			k.lose(errLeaseFenced)
			return
		}
		if k.renew(e, run, lease, d, &ok) {
			return
		}
	}
}

// renew sends one renewal. It reports whether the keeper is done: the lease
// was lost.
func (k *keeper) renew(e *Engine, run workflow.RunID, lease journal.Lease, d time.Duration, ok *time.Time) bool {
	sent := e.opt.clock.Now()
	cancel, err := e.be.Renew(k.ctx, run, lease, d)
	k.slowest = max(k.slowest, e.opt.clock.Now().Sub(sent))
	switch {
	case errors.Is(err, journal.ErrLeaseLost), errors.Is(err, workflow.ErrNotFound):
		k.lose(journal.ErrLeaseLost)
		return true
	case err != nil:
		if k.ctx.Err() == nil {
			e.logf(slog.LevelWarn, "lease renewal failed", "run", run, "err", err)
		}
		return false
	}
	*ok = sent
	if cancel {
		k.cancel(workflow.ErrCancelled) // the pass stops; its settle ends the run cancelled
	}
	return false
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
