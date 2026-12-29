package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// errDrained stops a worker that drained.
var errDrained = errors.New("engine: the worker drained")

// Start runs the worker until ctx ends or Drain returns: it writes its
// schedules, then claims and runs passes. A failed claim is logged and tried
// again at the next poll; it never ends the loop.
func (w *Worker) Start(ctx context.Context) error {
	if err := w.begin(ctx); err != nil {
		return err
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
	hk := housekeeping{next: w.e.opt.clock.Now().Add(housekeepEvery), unserved: map[versionKey]bool{}}
	for {
		wake, freed := w.e.wake.C(), w.freed.C()
		w.housekeep(ctx, &hk) // before the step, so Idle's quiet step comes after it
		busy := w.step(ctx)
		if ctx.Err() != nil {
			w.passes.Wait()
			if errors.Is(context.Cause(ctx), errDrained) {
				return nil
			}
			return context.Cause(ctx)
		}
		if busy {
			continue // a claim that filled its slots may find more due work
		}
		t := w.e.opt.clock.NewTimer(w.e.opt.poll)
		select {
		case <-ctx.Done():
		case <-wake:
		case <-freed:
		case <-t.C():
		}
		t.Stop()
	}
}

// begin checks the worker and writes its schedules, once.
func (w *Worker) begin(ctx context.Context) error {
	if w.e.opt.startOnly {
		return fmt.Errorf("%w: a start-only engine runs no worker", workflow.ErrMisuse)
	}
	if err := w.needs(); err != nil {
		return err
	}
	if w.e.opt.retention > 0 && !w.e.Has(CapPrune) {
		return fmt.Errorf("engine: a retention is set: %w", unsupported(CapPrune))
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

// housekeepEvery is how often the loop prunes and looks for unserved runs
// (design 6.4, "every few minutes").
const housekeepEvery = 5 * time.Minute

// pruneChunk is how many runs one Prune call deletes; pruneChunks bounds the
// calls of one round, and one lease its time, so neither a backlog nor a slow
// store holds the loop for long: the rest
// waits for the next round.
const (
	pruneChunk  = 500
	pruneChunks = 20
)

// housekeeping is the loop's periodic work: when it is next due, on the
// engine's clock, and the unserved versions already reported.
type housekeeping struct {
	next     time.Time
	unserved map[versionKey]bool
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
}

// prune deletes final runs that ended more than the retention ago, by the
// backend's clock, in chunks (design 6.4); off when no retention is set.
func (w *Worker) prune(ctx context.Context) {
	p, ok := w.e.be.(Pruner)
	if w.e.opt.retention <= 0 || !ok {
		return
	}
	now, err := w.e.now(ctx)
	if err != nil {
		w.e.logf(slog.LevelWarn, "prune skipped", "err", err)
		return
	}
	before := now.Add(-w.e.opt.retention)
	req := PruneRequest{Before: before, KeysBefore: w.e.keysBefore(now), N: pruneChunk}
	ctx, cancel := w.e.bounded(ctx) // the round, not each call: a slow store never holds up claims and ticks for long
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
	idle := w.state.running == 0 // before the claim: a pass that ends after it may have made work due that the claim did not see
	w.mu.Unlock()
	n := w.claim(ctx)
	fired := 0
	if !w.e.opt.noScheduler {
		fired = w.fireDue(ctx)
	}
	w.mu.Lock()
	w.state.steps++
	if n == 0 && fired == 0 && idle {
		w.state.quiet = w.state.steps
	}
	full := w.state.running >= w.opt.slots
	w.mu.Unlock()
	w.looped.Notify()
	return (n > 0 || fired > 0) && !full
}

// claim takes due runs for the free slots and starts a pass for each.
func (w *Worker) claim(ctx context.Context) int {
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
	req := ClaimRequest{Node: w.node, Manual: w.opt.manual, Flows: w.served(), Max: max(free, 0), Lease: w.e.opt.lease, Holds: w.holds(),
		LiveWithin: w.opt.liveWithin}
	if len(w.opt.queues) > 0 && w.e.Has(CapQueue) {
		req.Queues = w.opt.queues
	}
	sent := w.e.opt.clock.Now()
	var cs []Claimed
	var ended []journal.Change
	err := w.e.backend(ctx, "Claim", func(ctx context.Context) (err error) { cs, ended, err = w.e.be.Claim(ctx, req); return err })
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "claim failed", "err", err)
		}
	}
	if err == nil {
		w.e.noticeChanges(ended, "")
	}
	for _, c := range cs {
		w.mu.Lock()
		w.state.running++
		w.mu.Unlock()
		w.passes.Add(1)
		go w.runPass(ctx, c, sent)
	}
	return len(cs)
}

// passEnded frees the pass's slot.
func (w *Worker) passEnded() {
	w.mu.Lock()
	w.state.running--
	w.mu.Unlock()
	w.passes.Done()
	w.freed.Notify()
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
	w.waitPasses(context.Background())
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

// Idle returns once the worker has run a full step that claimed nothing,
// fired nothing and had no pass running, after Idle was called: everything
// due by the backend's clock has run. It is the barrier tests wait on
// instead of a quiet window.
func (w *Worker) Idle(ctx context.Context) error {
	w.mu.Lock()
	from := w.state.steps
	w.mu.Unlock()
	// ch is taken before every wake, so a step that ends between the wake and
	// the wait still closes it: no lost wakeup on a fake clock, where no poll
	// comes to wake the loop again.
	ch := w.looped.C()
	w.e.wake.Notify()
	for {
		w.mu.Lock()
		quiet := w.state.quiet > from+1 // a step under way when Idle was called may have missed what came just before
		quiet = quiet || w.state.ended  // a worker whose Start returned has nothing to wait for
		w.mu.Unlock()
		if quiet {
			return nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ch:
			ch = w.looped.C()
			w.e.wake.Notify() // on a fake clock no poll comes: ask for the next step
		}
	}
}

// Idle returns once every worker of the engine is idle (Worker.Idle).
func (e *Engine) Idle(ctx context.Context) error {
	e.mu.Lock()
	ws := append([]*Worker(nil), e.workers...)
	e.mu.Unlock()
	for _, w := range ws {
		if err := w.Idle(ctx); err != nil {
			return err
		}
	}
	return nil
}
