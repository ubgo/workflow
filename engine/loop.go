package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// errDrained stops a worker that drained.
var errDrained = errors.New("engine: the worker drained")

// Start runs the worker until ctx ends or Drain returns: it writes its
// schedules, then claims and runs passes. A failed claim is logged and tried
// again at the next poll; it never ends the loop. Stopped by ctx it answers
// ctx's cause, also when the stop cuts off the calls it begins with.
func (w *Worker) Start(ctx context.Context) error {
	if err := w.begin(ctx); err != nil {
		refused := errors.Is(err, workflow.ErrMisuse) || errors.Is(err, workflow.ErrUnsupported) || errors.Is(err, ErrWouldStrand)
		if cause := context.Cause(ctx); cause != nil && !refused && !errors.Is(err, cause) {
			return fmt.Errorf("%w: %w", cause, err) // a driver may name its own timeout, not the ctx
		}
		return err // a refusal stands alone: a host that passes over a stop still reads it
	}
	ctx, stop := context.WithCancelCause(ctx)
	w.mu.Lock()
	w.stop = stop
	if w.state.draining { // Drain came before the loop: it found no stop to call
		stop(errDrained)
	}
	w.mu.Unlock()
	defer stop(nil)
	go w.listen(ctx) // the backend's notifier, when it has one; ends with ctx
	defer func() {
		w.mu.Lock()
		w.state.ended = true
		w.mu.Unlock()
		w.looped.Notify() // an Idle waiting on this worker returns
	}()
	hk := housekeeping{next: w.e.opt.clock.Now().Add(housekeepEvery), unserved: map[versionKey]bool{}, blocked: map[string]bool{}}
	for {
		wake, wakes := w.e.wake.next()
		freed, frees := w.freed.next()
		w.look(wakes, frees)
		w.housekeep(ctx, &hk) // before the step, so Idle's quiet step comes after it
		busy := w.step(ctx)
		if ctx.Err() != nil {
			w.passes.Wait()
			w.leave(ctx)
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
	w.state.parked = true
	w.mu.Unlock()
	w.looped.Notify()
}

// begin checks the worker and writes its schedules, once.
func (w *Worker) begin(ctx context.Context) error {
	if w.e.opt.startOnly {
		return fmt.Errorf("%w: a start-only engine runs no worker", workflow.ErrMisuse)
	}
	if err := w.needs(); err != nil {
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
		w.looped.Notify()
	}
	return err
}

// housekeepEvery is how often the loop prunes and looks for unserved runs.
const housekeepEvery = 5 * time.Minute

// pruneChunk is how many runs one Prune call deletes; pruneChunks bounds the
// calls of one round, and one lease its time, so neither a backlog nor a slow
// store holds the loop for long: the rest waits for the next round.
const (
	pruneChunk  = 500
	pruneChunks = 20
)

// housekeeping is the loop's periodic work: when it is next due, on the
// engine's clock, and the unserved versions already reported.
type housekeeping struct {
	next     time.Time
	unserved map[versionKey]bool
	blocked  map[string]bool // limit keys and holders already warned of
}

// housekeep prunes and reports unserved runs when a round is due.
func (w *Worker) housekeep(ctx context.Context, hk *housekeeping) {
	now := w.e.opt.clock.Now()
	if now.Before(hk.next) {
		return
	}
	hk.next = now.Add(housekeepEvery)
	defer w.e.recovered("housekeeping", nil) // a panic skips the round: the next comes as usual
	w.prune(ctx)
	w.reportUnserved(ctx, hk.unserved)
	w.reportLimitWaits(ctx, hk.blocked)
}

// prune deletes final runs that ended more than the retention ago, by the
// backend's clock, in chunks; off when no retention is set.
func (w *Worker) prune(ctx context.Context) {
	if w.e.opt.retention <= 0 {
		return
	}
	p, err := backend.As[backend.Pruner](w.e.be, backend.CapPrune)
	if err != nil { // begin refused to start without it
		return
	}
	now, err := w.e.now(ctx)
	if err != nil {
		w.e.logf(slog.LevelWarn, "prune skipped", "err", err)
		return
	}
	before := now.Add(-w.e.opt.retention)
	req := backend.PruneRequest{Before: before, KeysBefore: w.e.keysBefore(now), N: pruneChunk}
	// the round, not each call: a slow store never holds up claims and ticks for
	// long
	ctx, cancel := w.e.bounded(ctx)
	defer cancel()
	for range pruneChunks {
		var n int
		err := w.e.backend(ctx, "Prune", func(ctx context.Context) (err error) { n, err = p.Prune(ctx, req); return err })
		if err != nil {
			if ctx.Err() == nil {
				w.e.logf(slog.LevelWarn, "prune failed", "err", err)
			}
			return
		}
		if n < pruneChunk {
			return
		}
	}
}

// step is one turn of the loop: claim what fits the free slots, fire due
// schedules. It reports whether it found work, so the loop looks again at
// once.
func (w *Worker) step(ctx context.Context) (found bool) {
	defer w.e.recovered("loop step", nil) // a panic finds nothing: the loop waits a poll
	w.mu.Lock()
	// before the claim: a pass that ends after it may have made work due that the
	// claim did not see
	idle := w.state.running == 0
	w.mu.Unlock()
	n, ended, err := w.claim(ctx)
	if err == nil {
		w.beat(ctx)
	}
	fired := 0
	if !w.e.opt.noScheduler {
		var ferr error
		fired, ferr = w.fireDue(ctx)
		err = errors.Join(err, ferr)
	}
	if n > 0 || ended || fired > 0 {
		w.e.moves.Add(1)
	}
	w.mu.Lock()
	w.state.failed = err
	w.state.quiet = n == 0 && !ended && fired == 0 && err == nil && idle
	full := w.state.running >= w.opt.slots
	w.mu.Unlock()
	w.looped.Notify()
	return (n > 0 || fired > 0) && !full
}

// claim takes due runs for the free slots and starts a pass for each. ended
// says that the claim changed runs it did not hand out: one asked to cancel
// ends there, which may wake its parent. A worker that was told to stop claims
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
		Holds:      w.holds(),
		LiveWithin: w.opt.liveWithin,
	}
	if len(w.opt.queues) > 0 && w.e.Has(backend.CapQueue) {
		req.Queues = w.opt.queues
	}
	sent := w.e.opt.clock.Now()
	var cs []backend.Claimed
	var changed []journal.Change
	err = w.e.backend(ctx, "Claim", func(ctx context.Context) (err error) { cs, changed, err = w.e.be.Claim(ctx, req); return err })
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

// passEnded frees the pass's slot.
func (w *Worker) passEnded() {
	// before the slot is free: what the pass made due is looked for again (Idle)
	w.e.moves.Add(1)
	w.mu.Lock()
	w.state.running--
	// under the lock, with the count: Idle never sees one without the other
	w.freed.Notify()
	w.mu.Unlock()
	w.passes.Done()
}

// Drain stops claiming, lets the running passes finish or park, and returns
// once they have; Start then returns nil. A pass that ctx interrupts is given
// back with no try counted.
func (w *Worker) Drain(ctx context.Context) error {
	w.mu.Lock()
	w.state.draining = true
	stop := w.stop
	w.mu.Unlock()
	w.waitPasses(ctx)
	if stop != nil {
		stop(errDrained)
	}
	// no bound: Drain returns once every pass has, and a stopped pass ends by
	// itself
	w.waitPasses(context.WithoutCancel(ctx))
	return ctx.Err()
}

// waitPasses returns once no pass runs and no claim is in flight, or when ctx
// ends. It reads the counts under the lock rather than waiting on passes: a
// claim in flight may still add to passes, and a WaitGroup must not gain a
// pass from zero while someone waits on it.
func (w *Worker) waitPasses(ctx context.Context) {
	for {
		w.mu.Lock()
		idle := w.state.running == 0 && w.state.claiming == 0
		freed, looped := w.freed.C(), w.looped.C()
		w.mu.Unlock()
		if idle {
			return
		}
		select {
		case <-freed:
		case <-looped:
		case <-ctx.Done():
			return
		}
	}
}
