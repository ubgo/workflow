package engine

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Worker claims runs of the flows registered with it and runs their passes.
type Worker struct {
	e      *Engine
	since  time.Time // when Start began, by the backend's clock
	node   string    // the engine's node; of its second worker "<node>/2", and so on
	opt    workerOptions
	mu     sync.Mutex
	defs   map[string]map[int]workflow.Definition
	scheds []workflow.ScheduleDef
	state  workerState
	passes sync.WaitGroup
	freed  *waker // a pass ended, so a slot is free
	looped *waker // a loop step ended, or the loop parked (Idle)
	stop   context.CancelCauseFunc
	beaten time.Time // when the loop last sent a heartbeat; its own
	stuck  int       // schedules whose tick failed in the last step; the loop's own
}

type workerState struct {
	started, draining bool
	ended             bool // Start returned
	running           int
	claiming          int    // claims in flight: their runs are not counted in running yet
	quiet             bool   // the last step found nothing, with no pass running and no error (Idle)
	failed            error  // of the last step's claim and schedule ticks
	parked            bool   // the loop waits for a wake, a free slot or its poll (Idle)
	sawWake, sawFreed uint64 // the changes there were when the last step began
}

type workerOptions struct {
	queues      []string
	slots       int
	needs       []backend.Capability
	maxOf       []maxOf
	outside     func(ctx context.Context, key string) (int, error)
	liveWithin  time.Duration
	strict      bool
	manual      bool
	unserved    time.Duration
	holdsExtras []string
}

type maxOf struct {
	prefix string
	fn     func(ctx context.Context, key string) (backend.Limit, error)
}

// WorkerOption is an option of Engine.Worker.
type WorkerOption interface{ workerOpt(*workerOptions) }

type workerFunc func(*workerOptions)

func (f workerFunc) workerOpt(o *workerOptions) { f(o) }

// Queues are the queues the worker claims from; none: every queue. The
// default queue, where runs go that name none, is "": one worker with
// Queues("photos") and one with Queues("") keep slow photos from holding up
// the rest.
func Queues(names ...string) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.queues = append(o.queues, names...) })
}

// Slots is how many passes the worker runs at once; 0: ten.
func Slots(n int) WorkerOption { return workerFunc(func(o *workerOptions) { o.slots = n }) }

// Needs makes Register refuse (ErrUnsupported) on a backend without one of
// the abilities.
func Needs(caps ...backend.Capability) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.needs = append(o.needs, caps...) })
}

// MaxOf reads a limit key's cap at each admission from the app: for each key
// with the prefix, the answer is written to the key's row before room is
// checked. An error, or an invalid Limit, keeps the stored cap (the LimitBy
// maximum on a key's first admission) and is logged.
func MaxOf(prefix string, fn func(ctx context.Context, key string) (backend.Limit, error)) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.maxOf = append(o.maxOf, maxOf{prefix: prefix, fn: fn}) })
}

// HeldOutside counts the slots of a limit key that something other than this
// engine holds, such as a script that calls the same API: fn says how many, and
// they count against the key's cap at each admission. An error admits nothing
// under that key. An app that moves from v0.2 counts its live v0.2 runs with it.
func HeldOutside(fn func(ctx context.Context, key string) (int, error)) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.outside = fn })
}

// LiveWithin is how long a worker counts as live for its flows after its
// last claim or renewal; 0: one minute.
func LiveWithin(d time.Duration) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.liveWithin = d })
}

// StrictStrand makes Start refuse (ErrWouldStrand) while live runs of one of
// the worker's flows are pinned to an older version it has no body for.
func StrictStrand() WorkerOption { return workerFunc(func(o *workerOptions) { o.strict = true }) }

// ManualVersions makes a flow row this worker creates start in manual mode.
func ManualVersions() WorkerOption { return workerFunc(func(o *workerOptions) { o.manual = true }) }

// UnservedAfter is how long a due run with no live worker serving its
// version waits before the worker reports it; 0: five minutes.
func UnservedAfter(d time.Duration) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.unserved = d })
}

// Worker makes a worker on the engine. A nil option is passed over.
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
	w := &Worker{e: e, opt: o, defs: map[string]map[int]workflow.Definition{}, freed: newWaker(), looped: newWaker()}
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

// Register adds flow bodies. A flow may have several versions; each version
// once. A Ref has no body and is refused.
func (w *Worker) Register(defs ...workflow.Definition) error {
	if err := w.needs(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state.started {
		return fmt.Errorf("%w: Register after Start", workflow.ErrMisuse)
	}
	for _, d := range defs {
		if err := d.Err(); err != nil {
			return err
		}
		if !hostkit.SettingsOf(d).Body {
			return fmt.Errorf("%w: %s is a Ref: a worker runs only flows defined in this program", workflow.ErrMisuse, d.Name())
		}
		v := max(d.Version(), 1)
		if _, ok := w.defs[d.Name()][v]; ok {
			return fmt.Errorf("%w: flow %s version %d is registered twice", workflow.ErrMisuse, d.Name(), v)
		}
		if w.defs[d.Name()] == nil {
			w.defs[d.Name()] = map[int]workflow.Definition{}
		}
		w.defs[d.Name()][v] = d
		w.e.define(d)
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
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string]backend.ServedFlow{}
	for name, vs := range w.defs {
		f := backend.ServedFlow{Since: w.since}
		for v, d := range vs {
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

// definition is the body of a version this worker registered.
func (w *Worker) definition(flow string, v int) (workflow.Definition, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	d, ok := w.defs[flow][v]
	return d, ok
}

// holds are the keys this worker's codec has, as a claim names them.
func (w *Worker) holds() []string {
	c := w.e.opt.codec
	out := []string{journal.NeedCodec(c.Name())}
	if id, ok := journal.HashKeyID(hostkit.KeyHashScheme(c)); ok {
		out = append(out, journal.NeedHash(id))
	}
	return append(out, w.opt.holdsExtras...)
}
