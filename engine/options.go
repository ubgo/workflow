package engine

import (
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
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
// too.
func Clock(c clock.Clock) Option { return optionFunc(func(o *options) { o.clock = c }) }

// Codec sets the codec that inputs, results and signals pass through on their
// way to the backend and back. Use it to encrypt them (codec.Encrypted). Without
// it they are saved as JSON. Every process that runs or reads these runs needs
// the same codec: a run whose codec or key a worker does not have waits for a
// worker that has it.
func Codec(c workflow.Codec) Option { return optionFunc(func(o *options) { o.codec = c }) }

// Errors registers the app's own sentinel errors, so that errors.Is still finds
// them after an error was saved and read back. Without it a saved error keeps
// its text and the built-in sentinels only. Give the same table to every
// process.
func Errors(t *workflow.ErrorCodes) Option { return optionFunc(func(o *options) { o.codes = t }) }

// CheckGoroutines makes every pass look for a call that the flow made from a
// goroutine it started itself with go, which would make its history depend on
// luck. It is always on in test binaries. Turn it on in production to find such
// a flow there; it costs a little time at each call.
func CheckGoroutines() Option { return optionFunc(func(o *options) { o.checkGoroutines = true }) }

// Observe adds a function that is called after each saved record and each change
// of a run's status. Use it for metrics, logs and live pages. Several observers
// all get every notice, in the order they were added. It runs in the goroutine
// that made the change, so it must be quick. A panic in it is logged and changes
// no run, but one at the notice that a run starts gives that run back, to be
// tried again after GiveBackDelay.
func Observe(f workflow.Observer) Option {
	return optionFunc(func(o *options) { o.observers = append(o.observers, f) })
}

// Hook adds functions that run before and after every try of a call that really
// runs (Do and Run), not of one whose result is already saved. Use it for traces
// and timings: a Before may add values to the ctx of the try. The first Before
// runs first, and its After last. A hook cannot refuse or change a call. A panic
// in it is logged and nothing else happens.
func Hook(h ...workflow.Hooks) Option {
	return optionFunc(func(o *options) { o.hooks = append(o.hooks, h...) })
}

// Grace is how long a pass that was asked to stop waits for its running calls
// before it leaves them. Raise it when your calls need more time to finish at a
// deploy. The default is five seconds.
func Grace(d time.Duration) Option { return optionFunc(func(o *options) { o.grace = d }) }

// GiveBackDelay is how long a run waits before the next try when a worker had to
// give it back: its codec could not work, a function of the app that sets a
// limit failed, or the store refused. It keeps an outage from trying the same
// run without a pause. The default is thirty seconds.
func GiveBackDelay(d time.Duration) Option { return optionFunc(func(o *options) { o.giveBack = d }) }

// MaxReclaims is how many crashes of a worker one call may live through. A call
// that was running at that many crashes is not tried again: it fails for good
// with the code "abandoned", since it is likely to be what kills the worker. The
// default is five.
func MaxReclaims(n int) Option { return optionFunc(func(o *options) { o.maxReclaims = n }) }

// History sets how large the history of a run may grow: how many records it
// saves, and how many bytes of results. A run that goes beyond one of them
// fails. A flow that runs for long should use ContinueAsNew instead of a higher
// bound, since each pass reads the whole history. Zero keeps the default: 20,000
// records and 32 MB.
func History(records int, bytes int64) Option {
	return optionFunc(func(o *options) { o.history = journal.Limits{Records: records, Bytes: bytes} })
}

// Logger sets where the engine writes its own log lines: failed claims and
// renewals, runs that no worker can run, panics in hooks. Without it they go to
// stderr as JSON. nil discards them.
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
// notifies (backend.CapNotify); the poll finds the rest. The default is one
// second. A lower value asks the backend more often.
func Poll(d time.Duration) Option { return optionFunc(func(o *options) { o.poll = d }) }

// Lease is how long a claim holds a run before another worker may take it. It is
// renewed about three times in that time, so a call may run much longer. A
// shorter lease means a faster takeover after a crash and more writes. A worker
// that cannot reach the backend stops its passes before the lease ends. The
// default is thirty seconds.
func Lease(d time.Duration) Option { return optionFunc(func(o *options) { o.lease = d }) }

// Node names this process in the list of workers (Engine.Nodes) and on the runs
// it holds, such as the name of the pod. Two processes must not share a name.
// Without it each Engine gets a new id. The second worker of an engine is listed
// as "<id>/2", its third as "<id>/3".
func Node(id string) Option { return optionFunc(func(o *options) { o.node = id }) }

// StartOnly is for a process that starts, reads and changes runs but must never
// run one, such as a web server. Worker.Start then returns ErrMisuse.
func StartOnly() Option { return optionFunc(func(o *options) { o.startOnly = true }) }

// NoScheduler keeps this engine's workers from firing schedules. Use it when
// only some processes should. At least one process has to fire them, or no
// schedule starts anything.
func NoScheduler() Option { return optionFunc(func(o *options) { o.noScheduler = true }) }

// KeptKeys is how long the key of a run started with KeepKey still names it
// after the run was pruned. After that a start with the key makes a new run. The
// default is 90 days. It has an effect only where runs are pruned (Retention,
// Engine.Prune).
func KeptKeys(d time.Duration) Option { return optionFunc(func(o *options) { o.keptKeys = d }) }

// Retention deletes runs that are done or cancelled when they ended longer ago
// than d. Set it in production: by default runs are kept for ever and the tables
// grow. The workers delete in small parts, every few minutes. Failed runs stay,
// since a person may still continue them. Worker.Start returns ErrUnsupported
// when the backend cannot prune (backend.CapPrune).
func Retention(d time.Duration) Option { return optionFunc(func(o *options) { o.retention = d }) }

// fill gives each number that is not set, or not above 0, its default. It runs
// after the options, so an app may pass a setting of its own that nobody set.
func (o *options) fill() {
	orDefault(&o.poll, time.Second)
	orDefault(&o.lease, 30*time.Second)
	orDefault(&o.giveBack, 30*time.Second)
	orDefault(&o.keptKeys, 90*24*time.Hour)
	orDefault(&o.grace, 0)       // the pass has the default
	orDefault(&o.maxReclaims, 0) // the pass has the default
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
