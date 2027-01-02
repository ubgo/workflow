package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Start runs the worker. It blocks until ctx ends, and then returns the cause of
// ctx, or until Drain has finished, and then returns nil. First it writes the
// schedules and checks the versions of the runs that wait. When ctx ends,
// running passes are stopped, and each run is given back for another worker as soon as its
// calls returned; use Drain to let them finish. A claim that is on its way has five seconds
// to answer, and the runs it took are given back. Start returns after the backend's Notifier
// has, or after another five seconds when that one hangs. An error of the backend while it works
// is logged and tried again.
//
// It refuses to begin with ErrMisuse on a StartOnly engine or when it was
// started before, ErrUnsupported when the backend lacks something it needs,
// ErrWouldStrand under StrictStrand, and with the backend's error when that
// cannot be reached. After such a refusal it may be called again.
func (w *Worker) Start(ctx context.Context) error {
	if err := w.begin(ctx); err != nil {
		// a refusal without the cause: a host that ignores a stop still sees it
		return hostkit.WhyEnded(context.Cause(ctx), err, workflow.ErrMisuse, workflow.ErrUnsupported, ErrWouldStrand)
	}
	ctx, stop := context.WithCancelCause(context.WithValue(ctx, inWorker{}, true))
	w.mu.Lock()
	w.stop = stop
	if w.state.draining { // Drain came before the loop: it found no stop to call
		stop(errDrained)
	}
	w.mu.Unlock()
	defer stop(nil)
	silent := make(chan struct{})
	go func() { // the backend's notifier, when it has one; ends with ctx
		defer close(silent)
		w.listen(ctx)
	}()
	defer func() {
		w.mu.Lock()
		w.state.ended = true
		w.mu.Unlock()
		w.looped.notify() // an Idle waiting on this worker returns
	}()
	hk := newHousekeeping(w.e.opt.clock.Now().Add(rand.N(housekeepFirst)))
	for {
		wake, wakes := w.e.wake.next()
		freed, frees := w.freed.next()
		w.look(wakes, frees)
		w.housekeep(ctx, hk) // before the loop parks, so Idle sees a round that was due
		busy := w.step(ctx)
		if ctx.Err() != nil {
			w.passes.Wait()
			w.rounds.Wait()
			w.leave(ctx, silent)
			if errors.Is(context.Cause(ctx), errDrained) {
				return nil
			}
			return context.Cause(ctx)
		}
		if busy {
			continue // a claim that filled its slots may find more due work
		}
		t := w.e.opt.clock.NewTimer(w.e.opt.poll)
		w.park() // after the timer: a clock moved from now on fires it
		select {
		case <-ctx.Done():
		case <-wake:
		case <-freed:
		case <-t.C():
		}
		t.Stop()
	}
}

// look marks the loop as busy with a step that sees every change counted.
func (w *Worker) look(wakes, frees uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.state.parked, w.state.quiet, w.state.sawWake, w.state.sawFreed = false, false, wakes, frees
}

// park marks the loop as waiting.
func (w *Worker) park() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.state.parked = true
	w.looped.notify() // under the lock, with the state: idle never sees one without the other
}

// begin checks the worker and writes its schedules, once.
func (w *Worker) begin(ctx context.Context) error {
	if w.e.opt.startOnly {
		return fmt.Errorf("%w: a start-only engine runs no worker", workflow.ErrMisuse)
	}
	if err := cmp.Or(hostkit.CheckNode(w.e.opt.node), hostkit.CheckCodec(w.e.opt.codec), w.needs()); err != nil {
		return err
	}
	if w.e.opt.retention > 0 && !w.e.Has(backend.CapPrune) {
		return fmt.Errorf("engine: a retention is set: %w", backend.Unsupported(backend.CapPrune))
	}
	w.mu.Lock()
	if w.state.started {
		w.mu.Unlock()
		return fmt.Errorf("%w: the worker was started already", workflow.ErrMisuse)
	}
	w.state.started, w.state.ended = true, false
	w.mu.Unlock()
	since, err := w.e.now(ctx)
	if err == nil {
		w.since = since
		err = w.strandCheck(ctx)
	}
	if err == nil {
		err = w.putSchedules(ctx)
	}
	if err != nil { // a refused start may be tried again
		w.mu.Lock()
		w.state.started, w.state.ended = false, true
		w.mu.Unlock()
		w.looped.notify()
	}
	return err
}

// step is one turn of the loop: claim what fits the free slots, and ask for a round
// of the due schedules. It reports whether it found work, so the loop looks again at
// once.
func (w *Worker) step(ctx context.Context) (found bool) {
	w.e.lives("loop step", func() { found = w.turn(ctx) }, nil) // a panic finds nothing: the loop waits a poll
	return found
}

func (w *Worker) turn(ctx context.Context) (found bool) {
	w.mu.Lock()
	// before the claim: a pass that ends after it may have made work due that the
	// claim did not see
	idle := w.state.running == 0
	w.mu.Unlock()
	n, ended, err := w.claimAgain(ctx)
	if err == nil {
		w.beat(ctx)
	}
	w.fireSchedules(ctx) // after the claim, which says what this worker serves
	if n > 0 || ended {
		w.e.moves.Add(1)
	}
	w.mu.Lock()
	w.state.failed = err
	w.state.quiet = n == 0 && !ended && err == nil && idle
	full := w.state.running >= w.opt.slots
	w.mu.Unlock()
	w.looped.notify()
	return (n > 0 || ended) && !full
}

// claimAgain is claim, with a pause after one that failed.
func (w *Worker) claimAgain(ctx context.Context) (n int, ended bool, err error) {
	asked := w.asked.Load()
	if w.claims.waits(asked) {
		return 0, false, w.claims.err
	}
	n, ended, err = w.claim(ctx)
	switch {
	case err == nil:
		w.claims.worked()
	case ctx.Err() == nil:
		w.claims.failed(err, w.e.opt.poll, asked, w.freed.notify)
	}
	return n, ended, err
}

// againFirst is the pause after the first failure of something the loop finds again at each
// wake; each further failure doubles it.
const againFirst = 100 * time.Millisecond

// again is the pause before something that failed is tried once more. Without it a busy worker
// would try at each start, signal and end of a pass: that floods the log and a service that
// is down. Real time, since a test's clock may stand still. The zero value is no failure.
type again struct {
	err   error // of the last try; nil: it did not fail
	tries int   // in a row
	until time.Time
	wait  time.Duration
	asked uint64      // Worker.asked at the last try: a look that Idle asked for since then ends the pause
	look  *time.Timer // makes the loop look at the end of the pause; nil: nothing does
}

// waits reports whether it is too early for another try.
func (a *again) waits(asked uint64) bool {
	return a.err != nil && a.asked == asked && time.Now().Before(a.until)
}

// failed notes a try that failed. longest bounds the pause, and look, unless it is nil, is
// called at its end.
func (a *again) failed(err error, longest time.Duration, asked uint64, look func()) {
	a.stop()
	a.wait = min(max(2*a.wait, againFirst), longest)
	a.err, a.tries, a.asked = err, a.tries+1, asked
	a.until = time.Now().Add(a.wait)
	if look != nil {
		a.look = time.AfterFunc(a.wait, look)
	}
}

// stop takes back the look at the end of the pause: an Idle that ended the pause may have
// returned by then, and no look should be under way after it.
func (a *again) stop() {
	if a.look != nil {
		a.look.Stop()
	}
}

// worked notes a try that did not fail.
func (a *again) worked() {
	a.stop()
	*a = again{}
}

// claim takes due runs for the free slots and starts a pass for each. ended
// says that the claim changed runs it did not hand out: one asked to cancel
// ends there, which may wake its parent. A worker that was asked to stop claims
// nothing: a backend need not look at ctx, and the run could be the very one that
// the stop gave back.
func (w *Worker) claim(ctx context.Context) (n int, ended bool, err error) {
	if ctx.Err() != nil {
		return 0, false, ctx.Err()
	}
	w.mu.Lock()
	free := w.opt.slots - w.state.running
	if w.state.draining {
		free = 0
	}
	w.state.claiming++
	w.mu.Unlock()
	defer func() { // also after a panic: Drain waits for it
		w.mu.Lock()
		w.state.claiming--
		w.mu.Unlock()
	}()
	req := backend.ClaimRequest{
		Node:       w.node,
		Manual:     w.opt.manual,
		Flows:      w.served(),
		Max:        max(free, 0),
		Lease:      w.e.opt.lease,
		Holds:      w.e.holds(),
		LiveWithin: w.liveWithin(),
	}
	if len(w.opt.queues) > 0 && w.e.Has(backend.CapQueue) {
		req.Queues = w.opt.queues
	}
	sent := w.e.opt.clock.Now()
	var cs []backend.Claimed
	var changed []journal.Change
	actx, done := outlive(ctx, leaveWithin)
	defer done()
	err = w.e.backend(actx, "Claim", func(ctx context.Context) (err error) { cs, changed, err = w.e.be.Claim(ctx, req); return err })
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "claim failed", "err", err)
		}
		changed = nil
	}
	w.e.noticeChanges(changed, "")
	for _, c := range cs {
		w.mu.Lock()
		w.state.running++
		w.mu.Unlock()
		w.passes.Add(1)
		go w.runPass(ctx, c, sent)
	}
	return len(cs), len(changed) > 0, err
}

// outlive is ctx for a claim that is on its way: it goes on for a while after ctx has
// ended. Cut off while it is saved, a claim may have leased runs that nobody hears of: they
// would wait until the lease ends, and count as taken by a worker that died. The caller
// must call done.
func outlive(ctx context.Context, while time.Duration) (longer context.Context, done func()) {
	longer, cancel := context.WithCancel(context.WithoutCancel(ctx))
	off := context.AfterFunc(ctx, func() {
		select {
		case <-longer.Done():
		case <-time.After(while):
			cancel()
		}
	})
	return longer, func() { off(); cancel() }
}

// passEnded frees the pass's slot.
func (w *Worker) passEnded() {
	// before the slot is free: what the pass made due is looked for again (Idle)
	w.e.moves.Add(1)
	w.mu.Lock()
	w.state.running--
	// under the lock, with the count: Idle never sees one without the other
	w.freed.notify()
	w.mu.Unlock()
	w.passes.Done()
}
