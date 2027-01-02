package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Worker takes runs that are due from the backend and runs them, in this
// process. Make it with Engine.Worker, give it the flows with Register and the
// schedules with Schedule, then call Start.
type Worker struct {
	e      *Engine
	since  time.Time // when Start began, by the backend's clock
	node   string    // the engine's node; of its second worker "<node>/2", and so on
	opt    workerOptions
	mu     sync.Mutex
	bodies bodies // the ones Register got
	scheds []workflow.ScheduleDef
	state  workerState
	passes sync.WaitGroup
	rounds sync.WaitGroup // of housekeeping and of schedules, one of each at a time
	freed  *waker         // a pass ended, so a slot is free
	looped *waker         // a loop step ended, or the loop parked (Idle)
	stop   context.CancelCauseFunc
	beaten time.Time     // when the loop last sent a heartbeat; its own
	claims again         // of the claim; the loop's own
	ticks  again         // of the read of the due schedules; the schedule round's own
	stuck  []stuckTick   // the schedules whose tick failed, the one that waits longest first; the schedule round's own
	asked  atomic.Uint64 // the looks that Idle asked for so far
}

type workerState struct {
	started, draining bool
	ended             bool // Start returned
	running           int
	claiming          int    // claims in flight: their runs are not counted in running yet
	quiet             bool   // the last step found nothing, with no pass running and no error (Idle)
	failed            error  // of the last step's claim
	parked            bool   // the loop waits for a wake, a free slot or its poll (Idle)
	keeping           bool   // a round of housekeeping is under way
	firing, fireAgain bool   // a round of schedules is under way, and another was asked for
	unfired           error  // of the last round of schedules
	sawWake, sawFreed uint64 // the changes there were when the last step began
}

// Worker makes a worker. It does nothing before Start. An engine may have
// several, such as one for each queue. A nil option is skipped.
func (e *Engine) Worker(opts ...WorkerOption) *Worker {
	var o workerOptions
	for _, op := range opts {
		if op != nil {
			op.workerOpt(&o)
		}
	}
	orDefault(&o.slots, 10)
	orDefault(&o.liveWithin, time.Minute)
	orDefault(&o.unserved, 5*time.Minute)
	w := &Worker{e: e, opt: o, freed: newWaker(), looped: newWaker()}
	e.mu.Lock()
	w.node = e.opt.node
	// a node declares one list of flows, so a second worker is a node of its own
	if n := len(e.workers); n > 0 {
		w.node = fmt.Sprintf("%s/%d", e.opt.node, n+1)
	}
	e.workers = append(e.workers, w)
	e.mu.Unlock()
	return w
}

// Register gives the worker the flows it runs. Call it before Start. A flow may
// be registered in several versions, so that runs started on an old one can
// finish. Give each worker the flows of its queues (Queues): two workers of one
// engine may both register the same flow.
//
// It returns ErrMisuse after Start, for a version registered twice and for a
// Ref, which has no code to run; ErrUnsupported when the backend lacks something
// the worker needs (Needs); and the error of a flow that Define refused. With an
// error none of defs is registered, so the call may be made again without the bad one.
func (w *Worker) Register(defs ...workflow.Definition) error {
	if err := w.needs(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state.started {
		return fmt.Errorf("%w: Register after Start", workflow.ErrMisuse)
	}
	given := map[versionKey]bool{}
	for _, d := range defs {
		if err := d.Err(); err != nil {
			return err
		}
		if !hostkit.SettingsOf(d).Body {
			return fmt.Errorf("%w: %s is a Ref: a worker runs only flows defined in this program", workflow.ErrMisuse, d.Name())
		}
		k := versionKey{d.Name(), versionOf(d)}
		if _, twice := w.bodies.exact(k.flow, k.pin); twice || given[k] {
			return fmt.Errorf("%w: flow %s version %d is registered twice", workflow.ErrMisuse, k.flow, k.pin)
		}
		given[k] = true
	}
	for _, d := range defs {
		w.bodies.add(d)
		w.e.bodies.add(d)
	}
	return nil
}

// needs refuses a backend without an ability the worker needs.
func (w *Worker) needs() error {
	for _, c := range w.opt.needs {
		if err := w.e.need(c); err != nil {
			return err
		}
	}
	return nil
}

// served is what this worker declares with each claim.
func (w *Worker) served() map[string]backend.ServedFlow {
	out := map[string]backend.ServedFlow{}
	for _, name := range w.bodies.flows() {
		f := backend.ServedFlow{Since: w.since}
		for v, d := range w.bodies.versions(name) {
			s := hostkit.SettingsOf(d)
			f.Versions = append(f.Versions, backend.ServedVersion{
				Version:      v,
				UpgradeFrom:  d.UpgradeFrom(),
				ContinueFrom: d.ContinueFrom(),
				Queue:        s.Queue,
				Timeout:      s.Timeout,
				SkipWhenFull: s.SkipWhenFull,
				Accepts:      accepted(d),
			})
		}
		slices.SortFunc(f.Versions, func(a, b backend.ServedVersion) int { return a.Version - b.Version })
		out[name] = f
	}
	return out
}

// accepted are the names of the signals a body accepts, sorted; never nil.
func accepted(d workflow.Definition) []string {
	out := []string{}
	for _, s := range d.Accepts() {
		out = append(out, s.Name)
	}
	slices.Sort(out)
	return out
}

// holds answers one claim what the engine's codec has (ClaimRequest.Holds). The
// codec is the host's code, and the backend may ask from inside a transaction, so
// the codec is asked once for each need, and one that panics has nothing.
func (e *Engine) holds() func(need string) bool {
	var mu sync.Mutex
	told := map[string]bool{}
	return func(need string) bool {
		mu.Lock()
		defer mu.Unlock()
		has, asked := told[need]
		if asked {
			return has
		}
		if err := guard("the codec, asked for a key", func() error { has = codecHas(e.opt.codec, need); return nil }); err != nil {
			e.logf(slog.LevelError, "the codec did not say whether it has a key: runs that need it are not claimed here", "need", need, "err", err)
		}
		told[need] = has
		return has
	}
}

// codecHas reports whether a host with codec c has what need names. Every host
// reads JSON.
func codecHas(c journal.Codec, need string) bool {
	if need == journal.NeedCodec(c.Name()) || need == journal.NeedCodec(journal.JSONCodec) {
		return true
	}
	// the key it hashes with is one it has, whatever its Holds says
	if k, ok := c.(journal.KeyHasher); ok && need == journal.NeedHash(k.KeyHashID()) {
		return true
	}
	k, ok := c.(journal.KeyHolder)
	return ok && k.Holds(need)
}

// errDrained stops a worker that drained.
var errDrained = errors.New("engine: the worker drained")

// Drain stops the worker gently: it takes no new run, fires no more schedules, lets
// the running ones finish or come to a wait, and returns when none is left. Start
// then returns nil. Wait for that too before you close the database: Start still
// takes the worker off the list of the living, and one that could not stays on it for
// a while. For the engine's last worker it also waits until the backend's Notifier has
// returned. It gives both up after about five seconds.
//
// Call it at a deploy, with a ctx that ends a little before the platform kills the
// process. When ctx ends first, the passes still running are stopped, their runs are given
// back for another worker with no try counted, and Drain returns the error of ctx. To stop
// is to end the ctx of each call and wait until the call returns: an action that ignores
// its ctx holds Drain up for as long as it works.
//
// It may be called again, and on a worker that does not run: before Start, after a
// Start that was refused, or after the end. It then waits for nothing. A Start that
// comes after it takes no run and returns nil.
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

// waitPasses returns once no pass runs, no claim is in flight and no schedule fires, or when
// ctx ends. It reads the counts under the lock rather than waiting on passes: a claim in
// flight may still add to passes, and a WaitGroup must not gain a pass from zero while someone
// waits on it.
func (w *Worker) waitPasses(ctx context.Context) {
	for {
		w.mu.Lock()
		idle := w.state.running == 0 && w.state.claiming == 0 && !w.state.firing
		freed, looped := w.freed.changed(), w.looped.changed()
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
