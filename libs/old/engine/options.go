package engine

import (
	"context"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

type options struct {
	clock           clock.Clock
	codec           journal.Codec
	codes           *workflow.ErrorCodes
	observers       []journal.Observer
	hooks           []journal.Hooks
	grace           time.Duration
	giveBack        time.Duration
	maxReclaims     int
	checkGoroutines bool
	history         journal.Limits
	log             *slog.Logger
	poll            time.Duration
	lease           time.Duration
	node            string
	startOnly       bool
	noScheduler     bool
	keptKeys        time.Duration
	retention       time.Duration
	startIntercept  []workflow.StartInterceptor
}

// Option changes one setting of New. Every option has a default that suits most
// programs.
type Option interface{ engineOpt(*options) }

type optionFunc func(*options)

func (f optionFunc) engineOpt(o *options) { f(o) }

// Clock sets the clock of the engine's own timers: polls, lease renewals, and
// the moment a pass stops itself because its lease could not be renewed. Give it
// a clock.Fake in tests. The ends of leases and the times runs are due always
// follow the backend's clock, so a test gives the same fake clock to the backend
// too. nil keeps the real clock.
//
// A pass stops when its lease has run out by the running clock or by the wall clock, since
// the first may stand still while the machine is suspended. So a wall clock that is set
// forward by more than what is left of a lease costs the passes of that moment one repeat:
// their runs are taken up again when the leases end.
//
// While nobody moves a fake clock, no poll comes. A second process with one of its own
// then hears of no end that another process made, unless the backend notifies, and its
// Wait runs into the end of its ctx. Ask with Get there.
func Clock(c clock.Clock) Option {
	return optionFunc(func(o *options) {
		if c != nil {
			o.clock = c
		}
	})
}

// Codec sets the codec that inputs, results and signals pass through on their
// way to the backend and back. Use it to encrypt them (codec.Encrypted). Without
// it they are saved as JSON. Every process that runs or reads these runs needs
// the same codec: a run whose codec or key a worker does not have waits for a
// worker that has it. Each call of the codec has the time of one Lease at most, which
// its ctx tells it; then the run is given back and tried again, but a call whose result
// could not be sealed has failed with ErrUnsaved, and its Retry decides. nil keeps JSON.
func Codec(c workflow.Codec) Option {
	return optionFunc(func(o *options) {
		if c != nil {
			o.codec = c
		}
	})
}

// Errors registers the app's own sentinel errors, so that errors.Is still finds
// them after an error was saved and read back. Without it a saved error keeps
// its text and the built-in sentinels only. Give the same table to every
// process. nil is no table.
func Errors(t *workflow.ErrorCodes) Option { return optionFunc(func(o *options) { o.codes = t }) }

// CheckGoroutines makes every pass look for a call that the flow made from a
// goroutine it started itself with go, which would make its history depend on
// luck. It is always on in test binaries. Turn it on in production to find such
// a flow there; it costs a little time at each call.
func CheckGoroutines() Option { return optionFunc(func(o *options) { o.checkGoroutines = true }) }

// Observe adds a function that is called after each saved record and each change of a run's
// status. Use it for metrics, logs and live pages. Several observers all get every notice, in
// the order they were added. Runs are worked on side by side, and so are the branches of one
// run, so it may be called by several goroutines at once (see workflow.Observer). The worker,
// or the call of yours that made the change, waits for it, so it must be quick: nothing can
// end it, and one that blocks stops the worker. A panic in it is logged and changes no run,
// but one at the notice that a run starts gives that run back, to be tried again after
// GiveBackDelay. A start in the app's transaction (StartTx, Tx) gives no notice that the run
// was created, since the transaction may still be undone: to count runs, count those that
// begin. A nil function is skipped.
func Observe(f workflow.Observer) Option {
	return optionFunc(func(o *options) {
		if f != nil {
			o.observers = append(o.observers, f)
		}
	})
}

// Hook adds functions that run before and after every try of a call that really runs (Do
// and Run), not of one whose result is already saved. Use it for traces and timings: a
// Before may add values to the ctx of the try. The first Before runs first, and its After
// last. Each runs on a goroutine of its own, so what belongs to a goroutine, as the labels
// of a profile do, does not reach the call. A hook cannot refuse or change a call. A panic
// in it is logged and nothing else happens. Nothing ends a hook that blocks: it holds its
// run and the slot, so give what it asks for a time of its own.
func Hook(h ...workflow.Hooks) Option {
	return optionFunc(func(o *options) { o.hooks = append(o.hooks, h...) })
}

// InterceptStart adds functions that see every start before it is made: Start of a flow,
// Call and Spawn, and the ticks of schedules. Use them for rules that hold for all starts:
// refuse some, or add labels or a source. The first one is the outermost. An error it
// returns refuses the start: a child that is refused fails the call that asked for it, and
// a tick starts nothing. A panic refuses nothing: a pass that starts a child is given back,
// and a tick is tried again. The same happens when the function has no answer within one
// Lease: its ctx ends then, but for a Start, where it is the caller's. It must call next to
// go ahead, and next creates the run once however often it is called; no run id, no error
// and no call of next is ErrMisuse. Do not call next after you returned an error: that run
// would be made all the same. For a child or a tick it can change only labels, source,
// queue and priority. A nil function is skipped.
func InterceptStart(fns ...workflow.StartInterceptor) Option {
	return optionFunc(func(o *options) {
		for _, f := range fns {
			if f != nil {
				o.startIntercept = append(o.startIntercept, f)
			}
		}
	})
}

// Grace is how long a pass that stops waits for code of the flow that is in no call, before
// it leaves that code behind: the body of a plain job, or a branch of [workflow.Go] that
// computes or is blocked. As long is also how long a pass in which no call and no codec or store
// works may stand still before it counts as stuck. 0 or less is the default, five seconds.
//
// A body that is over waits without an end for a branch that stands still, since the branch may
// compute: after the Grace this worker logs a warning with the error of the body, and again
// later. Cancel the run if the branch is blocked (see [workflow.Go]).
//
// A call is waited for until it returns, however long that is. To give your calls time at a
// deploy, call [Worker.Drain] with a later deadline: when that is over, the ctx of each call
// ends at once, and no Grace puts that off. For the body of a plain job too the ctx ends
// then, and Grace is the time it has left. One that works on after it is left working while
// another worker may run the job again, and this worker logs a warning: let the job obey its
// ctx, or put the work in a call.
func Grace(d time.Duration) Option { return optionFunc(func(o *options) { o.grace = d }) }

// GiveBackDelay is how long a run waits before the next try when a worker had to
// give it back: its codec could not work, a function of the app that sets a
// limit failed, or the store refused. It keeps an outage from trying the same
// run without a pause. It is also the longest pause before a schedule whose tick failed is
// tried again: the first is 100 ms, and each one after it twice as long. 0 or less is the
// default, thirty seconds.
func GiveBackDelay(d time.Duration) Option { return optionFunc(func(o *options) { o.giveBack = d }) }

// MaxReclaims is how many crashes of a worker one call may live through. A call
// that was running at that many crashes is not tried again: it fails for good
// with the code "abandoned", since it is likely to be what kills the worker. A
// worker that lost its lease, such as in an outage of the database, counts as
// crashed. One that was stopped and gave its runs back, as at a deploy, does not.
// 0 or less is the default, five: there is no value for "never tried again".
//
// It is also how many passes of a run in a row may end because a write was too big
// for its time: a large result on a slow line. Then the run fails, and its error says
// the size and the time. Give the engine a longer [Lease], or save the value elsewhere
// and return a reference to it. A store that is down does not count here, and a store
// that cannot tell the two apart counts none.
func MaxReclaims(n int) Option { return optionFunc(func(o *options) { o.maxReclaims = n }) }

// History sets how large the history of a run may grow: how many records it saves, and how
// many bytes of results. A run that goes beyond one of them fails. A flow that runs for
// long should use ContinueAsNew instead of a higher bound, since each pass reads the whole
// history. The records counted are the calls and the waits, not the signals, which the
// warning on the run's page does count. 0 or less keeps the default of each: 20,000 records
// and 32 MB. More than 99,999 records counts as 99,999.
func History(records int, bytes int64) Option {
	return optionFunc(func(o *options) { o.history = journal.Limits{Records: records, Bytes: bytes} })
}

// Logger sets where the engine writes its own log lines: failed claims and
// renewals, runs that no worker can run, panics in hooks. Without it they go to
// [slog.Default], as New finds it. nil discards them. A line is written in the middle
// of the work, so a handler that blocks stops the worker.
func Logger(l *slog.Logger) Option {
	return optionFunc(func(o *options) {
		if l == nil {
			l = slog.New(slog.DiscardHandler)
		}
		o.log = l
	})
}

// Poll is how often an idle worker looks for work. Work that this process starts
// is picked up at once, and so is work of other processes on a backend that
// notifies (backend.CapNotify); the poll finds the rest. 0 or less is the default,
// one second. A lower value asks the backend more often. An idle worker shows only at
// its polls that it runs, so with a poll of more than 20 seconds a worker that
// crashed counts as running for longer than LiveWithin says: for three polls.
func Poll(d time.Duration) Option { return optionFunc(func(o *options) { o.poll = d }) }

// Lease is how long a claim holds a run before another worker may take it. It is
// renewed about three times in that time, so a call may run much longer. A
// shorter lease means a faster takeover after a crash and more writes. A worker
// that cannot reach the backend stops its passes before the lease ends. It is also the time
// that one call of the codec or of the backend has, so it stays well above the slowest answer
// of a key service. 0 or less is the default, thirty seconds.
func Lease(d time.Duration) Option { return optionFunc(func(o *options) { o.lease = d }) }

// Node names this process in the list of workers (Engine.Nodes) and on the runs
// it holds, such as the name of the pod. Two processes must not share a name.
// Without it each Engine gets a new id. The second worker of an engine is listed
// as "<id>/2", its third as "<id>/3". It is up to 128 bytes of UTF-8 without a zero
// byte: with any other Worker.Start returns ErrMisuse.
func Node(id string) Option { return optionFunc(func(o *options) { o.node = id }) }

// StartOnly is for a process that starts, reads and changes runs but must never
// run one, such as a web server. Worker.Start then returns ErrMisuse.
func StartOnly() Option { return optionFunc(func(o *options) { o.startOnly = true }) }

// NoScheduler keeps this engine's workers from firing schedules. Use it when
// only some processes should. At least one process has to fire them, or no
// schedule starts anything.
func NoScheduler() Option { return optionFunc(func(o *options) { o.noScheduler = true }) }

// KeptKeys is how long after its end a run started with KeepKey is still named by
// its key, also when the run itself was pruned. After that a start with the key
// makes a new run. 0 or less is the default, 90 days. The key stays as long as the run is
// there, so KeptKeys matters only where runs are pruned (Retention, Engine.Prune),
// and only when it is longer than Retention. Of several programs on one database that prune,
// the shortest KeptKeys counts for the keys of all: give them the same, also where it is the
// default of one of them.
func KeptKeys(d time.Duration) Option { return optionFunc(func(o *options) { o.keptKeys = d }) }

// Retention deletes runs that are done or cancelled when they ended longer ago than d, of
// every flow and every program on the same tables: the shortest Retention among them counts.
// Two stores in one database with a sqlstore.WithTablePrefix each have a Retention each.
// Set it in production: by default, and with 0 or less, runs are kept for ever and the
// tables grow. The workers delete in small parts, every few minutes, and again after ten
// seconds or more while some are left: 10,000 runs at a time, so never more than 1,000 a
// second for each worker, and less on a slow database. One that stays behind logs a
// warning. Failed runs stay, since a person may still continue them, and the undo of a run
// (package undo) stays as long as that run. A run that undo.Run marked counts as ended at
// the last such call: when an undo fails, call Run again within d, or the run goes with
// what it still has to give back. Of a live run that goes on with ContinueAsNew, the
// history of the generations that ended longer ago goes too, and with it the ids of the
// signals they took (workflow.DeliveryID), the children they started and what undid those:
// 500 such live runs every few minutes for each worker, with no warning when more are left
// (Engine.Prune with a larger n takes more). Else a child stays as long as its parent.
//
// Each generation that is kept costs every write of its run: over SQL the write reads the
// history of all of them. In one measured app with about a generation a month, a step took
// twice as long with three years of history as with one month.
//
// There is no time for one flow alone. What you need of some runs for longer, keep in a table
// of your own or with package recorder, or give those flows a store of their own
// (sqlstore.WithTablePrefix). Each store counts its limits and keeps its keys apart, and a flow
// cannot Call a run of the other: it starts one there, and gets its answer, by Start and Send
// in a Do.
//
// Worker.Start returns ErrUnsupported when the backend cannot prune (backend.CapPrune).
func Retention(d time.Duration) Option { return optionFunc(func(o *options) { o.retention = d }) }

// fill gives each number that is not set, or not above 0, its default. It runs
// after the options, so an app may pass a setting of its own that nobody set.
func (o *options) fill() {
	orDefault(&o.poll, time.Second)
	orDefault(&o.lease, 30*time.Second)
	orDefault(&o.giveBack, 30*time.Second)
	orDefault(&o.keptKeys, 90*24*time.Hour)
	orDefault(&o.grace, 0) // the pass has the default
	orDefault(&o.maxReclaims, journal.DefaultMaxReclaims)
	orDefault(&o.history.Records, 0)
	orDefault(&o.history.Bytes, 0)
	orDefault(&o.retention, 0) // never pruned
}

// orDefault sets a number that is not above 0 to def.
func orDefault[N ~int | ~int64](n *N, def N) {
	if *n <= 0 {
		*n = def
	}
}

type workerOptions struct {
	queues     []string
	slots      int
	needs      []backend.Capability
	maxOf      []maxOf
	outside    func(ctx context.Context, key string) (int, error)
	liveWithin time.Duration
	strict     bool
	manual     bool
	unserved   time.Duration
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
// takes no slot. 0 or less is the default, ten.
func Slots(n int) WorkerOption { return workerFunc(func(o *workerOptions) { o.slots = n }) }

// Needs names abilities the backend must have for this worker. Register and
// Start return ErrUnsupported when one is missing, so that a wrong setup shows
// at the start and not at the first run that needs it.
func Needs(caps ...backend.Capability) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.needs = append(o.needs, caps...) })
}

// MaxOf lets the app decide how many runs may hold a limit at once, such as from a setting per
// customer. fn is asked for each limit key that starts with prefix whenever a run is about to be
// let in, so it must be quick. Its answer replaces the maximum given in LimitBy. When it fails, has
// no answer within one Lease, or returns a Limit that is not valid, the last known maximum stays
// and the log says so. Of several MaxOf the first one whose prefix fits a key answers for it,
// alone, so give the longer prefix first. A nil fn is skipped.
//
// A Start does not ask it. One with SkipWhenFull goes by the last answer, so a higher
// number counts for it once a run of the key was let in again. When no run of the key is
// queued, running or holding a place, the Start makes its run even after an answer of 0:
// the run waits, and asks again.
func MaxOf(prefix string, fn func(ctx context.Context, key string) (backend.Limit, error)) WorkerOption {
	return workerFunc(func(o *workerOptions) {
		if fn != nil {
			o.maxOf = append(o.maxOf, maxOf{prefix: prefix, fn: fn})
		}
	})
}

// HeldOutside counts what else uses a limit besides the runs of this engine, such as a
// script that calls the same API. fn returns how many slots of a limit key are in use
// outside, and they count as taken each time a run is about to be let in, so it must be
// quick. When it fails, or has no answer within one Lease, no run with that key is let in.
// A number below 0 counts as 0, and is logged. A worker has one such function: of several
// HeldOutside the last one counts, so count everything in it. A nil fn is skipped.
//
// It does not keep the place of a failed run: once that run is resumed it waits like any
// other, and another may take its place first, or it waits for the place that it is itself
// counted for. A place that stays taken is a row in a table of your own: see workflow.Flow.LimitBy.
func HeldOutside(fn func(ctx context.Context, key string) (int, error)) WorkerOption {
	return workerFunc(func(o *workerOptions) {
		if fn != nil {
			o.outside = fn
		}
	})
}

// LiveWithin is how long a worker still counts as running after its last sign of
// life, when the backend decides which versions of a flow new runs may use. 0 or
// less is the default, one minute. Raise it when workers often lose the database for
// longer than that. It is never less than three times Poll, whatever is given
// here, or a healthy worker with nothing to do would count as gone. Give the
// workers of a flow the same LiveWithin and Poll: the last one that asked for work
// sets the time for all of them.
func LiveWithin(d time.Duration) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.liveWithin = d })
}

// StrictStrand makes Start return ErrWouldStrand when runs that have not ended
// need an old version of one of the worker's flows and no program serves it any
// more. A worker that still runs counts, also one that is about to stop. Without
// StrictStrand such runs are only logged. Use it to stop a deploy that
// removed old code too early.
//
// It does not guard a rollback: runs of a version newer than the bodies here wait
// until a worker has that version again, and the worker starts. It logs them once they
// have been due for UnservedAfter. To know of them at the start, look for entries of
// Engine.Versions that are not Served.
func StrictStrand() WorkerOption { return workerFunc(func(o *workerOptions) { o.strict = true }) }

// ManualVersions is for flows whose current version an operator sets
// (versions.SetCurrent) and not the workers. It applies to flows the backend
// sees for the first time; a flow it knows keeps its mode, which
// versions.SetCurrent and versions.FollowFleet change.
func ManualVersions() WorkerOption { return workerFunc(func(o *workerOptions) { o.manual = true }) }

// UnservedAfter is how long a run may be due with no worker that serves its
// version before this worker logs it as an error, whether the version is an old one
// or, after a rollback, a newer one, and with a key this worker's codec
// lacks before the worker logs a warning. 0 or less is the default, five minutes.
func UnservedAfter(d time.Duration) WorkerOption {
	return workerFunc(func(o *workerOptions) { o.unserved = d })
}
