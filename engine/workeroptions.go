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
