package engine

import (
	"context"
	"time"

	"github.com/ubgo/workflow/engine/backend"
)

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

// WorkerOption changes one setting of Engine.Worker.
type WorkerOption interface{ workerOpt(*workerOptions) }

type workerFunc func(*workerOptions)

func (f workerFunc) workerOpt(o *workerOptions) { f(o) }

// Queues makes the worker take runs from these queues only. Without it the
// worker takes from every queue. Runs that name no queue are in the queue "": a
// worker with Queues("photos") and one with Queues("") keep slow photos from
// holding up the rest. A queue that no worker names is never worked on. On a
// backend without queues (backend.CapQueue) it has no effect.
func Queues(names ...string) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.queues = append(o.queues, names...) })
}

// Slots is how many runs the worker works on at the same time. A run that waits
// takes no slot. The default is ten.
func Slots(n int) WorkerOption { return workerFunc(func(o *workerOptions) { o.slots = n }) }

// Needs names abilities the backend must have for this worker. Register and
// Start return ErrUnsupported when one is missing, so that a wrong setup shows
// at the start and not at the first run that needs it.
func Needs(caps ...backend.Capability) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.needs = append(o.needs, caps...) })
}

// MaxOf lets the app decide how many runs may hold a limit at once, such as from
// a setting per customer. fn is asked for each limit key that starts with prefix
// whenever a run is about to be let in, so it must be quick. Its answer replaces
// the maximum given in LimitBy. When it fails, or returns a Limit that is not
// valid, the last known maximum stays and the log says so.
func MaxOf(prefix string, fn func(ctx context.Context, key string) (backend.Limit, error)) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.maxOf = append(o.maxOf, maxOf{prefix: prefix, fn: fn}) })
}

// HeldOutside counts what else uses a limit besides the runs of this engine,
// such as a script that calls the same API. fn returns how many slots of a limit
// key are in use outside, and they count as taken each time a run is about to be
// let in, so it must be quick. When it fails, no run with that key is let in. An
// app that moves from v0.2 counts its live v0.2 runs with it.
func HeldOutside(fn func(ctx context.Context, key string) (int, error)) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.outside = fn })
}

// LiveWithin is how long a worker still counts as running after its last sign of
// life, when the backend decides which versions of a flow new runs may use. The
// default is one minute. Raise it when workers often lose the database for
// longer than that.
func LiveWithin(d time.Duration) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.liveWithin = d })
}

// StrictStrand makes Start return ErrWouldStrand when runs that have not ended
// need an old version of one of the worker's flows and no program serves it any
// more. Without it such runs are only logged. Use it to stop a deploy that
// removed old code too early.
func StrictStrand() WorkerOption { return workerFunc(func(o *workerOptions) { o.strict = true }) }

// ManualVersions is for flows whose current version an operator sets
// (versions.SetCurrent) and not the workers. It applies to flows the backend
// sees for the first time; a flow it knows keeps its mode, which
// versions.SetCurrent and versions.FollowFleet change.
func ManualVersions() WorkerOption { return workerFunc(func(o *workerOptions) { o.manual = true }) }

// UnservedAfter is how long a run may be due with no worker that serves its
// version before this worker logs it as an error. The default is five minutes.
func UnservedAfter(d time.Duration) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.unserved = d })
}
