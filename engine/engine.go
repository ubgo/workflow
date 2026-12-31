package engine

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// Engine starts runs and runs their passes over a Backend. It is a
// workflow.Host. One Engine serves any number of workers in its process.
type Engine struct {
	be     backend.Backend
	opt    options
	bodies bodies // every body a worker of this engine registered
	wake   *waker
	// moves counts what may make work due: a claim or a tick that found some,
	// and each pass that ended (Idle).
	moves atomic.Uint64
	mu    sync.Mutex
	// workers are the engine's workers, for Idle; mu guards them.
	workers []*Worker
}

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

// Option is an option of New.
type Option interface{ engineOpt(*options) }

type optionFunc func(*options)

func (f optionFunc) engineOpt(o *options) { f(o) }

// Clock sets the clock of the engine's timers: polls, lease renewals and the
// self-fence. Lease ends and due times are always the backend's clock.
func Clock(c clock.Clock) Option { return optionFunc(func(o *options) { o.clock = c }) }

// Codec sets the codec every payload of the engine's runs passes through.
func Codec(c workflow.Codec) Option { return optionFunc(func(o *options) { o.codec = c }) }

// Errors is the host's error table: the sentinels it registers survive the
// journal.
func Errors(t *workflow.ErrorCodes) Option { return optionFunc(func(o *options) { o.codes = t }) }

// CheckGoroutines finds a saved call made from a goroutine the pass did not
// start, on every pass. It is on in test binaries.
func CheckGoroutines() Option { return optionFunc(func(o *options) { o.checkGoroutines = true }) }

// Observe adds an observer of every saved record and run status change.
func Observe(f workflow.Observer) Option {
	return optionFunc(func(o *options) { o.observers = append(o.observers, f) })
}

// Hook adds watch-only hooks around every try of a call that really runs
// (Do, Run): the first Before runs first, its After last.
func Hook(h ...workflow.Hooks) Option {
	return optionFunc(func(o *options) { o.hooks = append(o.hooks, h...) })
}

// Grace is how long a stopped pass waits for its goroutines; 0: five seconds.
func Grace(d time.Duration) Option { return optionFunc(func(o *options) { o.grace = d }) }

// GiveBackDelay is how long a run waits when its pass gave it back because
// the codec could not work, so an outage does not run it in circles; 0:
// thirty seconds.
func GiveBackDelay(d time.Duration) Option { return optionFunc(func(o *options) { o.giveBack = d }) }

// MaxReclaims is how often one call may be found running after a crash
// before it fails for good with the code abandoned; 0: five.
func MaxReclaims(n int) Option { return optionFunc(func(o *options) { o.maxReclaims = n }) }

// History bounds one generation's history; zero values are the defaults
// (20,000 records, 32 MB of outputs).
func History(records int, bytes int64) Option {
	return optionFunc(func(o *options) { o.history = journal.Limits{Records: records, Bytes: bytes} })
}

// Logger sends the engine's own log lines (claim errors, stranded runs, a
// failed renewal) to l, the app's logger; without it they go to stderr as
// JSON, and nil discards them.
func Logger(l *slog.Logger) Option {
	return optionFunc(func(o *options) {
		if l == nil {
			l = slog.New(slog.DiscardHandler)
		}
		o.log = l
	})
}

// Poll is how often an idle worker claims; 0: one second.
func Poll(d time.Duration) Option { return optionFunc(func(o *options) { o.poll = d }) }

// Lease is how long a claim holds a run before another worker may take it;
// 0: thirty seconds. It is renewed about three times per lease.
func Lease(d time.Duration) Option { return optionFunc(func(o *options) { o.lease = d }) }

// Node names this process to the backend; "": a new id per Engine. An
// engine's second worker shows as "<id>/2", its third as "<id>/3".
func Node(id string) Option { return optionFunc(func(o *options) { o.node = id }) }

// StartOnly makes an engine that starts runs and reads them, and never runs
// a pass: Worker refuses to start.
func StartOnly() Option { return optionFunc(func(o *options) { o.startOnly = true }) }

// NoScheduler makes the engine's workers never fire schedules.
func NoScheduler() Option { return optionFunc(func(o *options) { o.noScheduler = true }) }

// KeptKeys is how long a kept key names its run after the run ended, for a
// backend that prunes; 0: 90 days.
func KeptKeys(d time.Duration) Option { return optionFunc(func(o *options) { o.keptKeys = d }) }

// Retention is how long a final run (done or cancelled) is kept after it
// ended; every few minutes the worker loop prunes older ones in chunks, on
// the engine's clock. 0, the default: never pruned. A worker
// refuses to start when the backend cannot prune (ErrUnsupported).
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

// New makes an engine over a backend. A nil option is passed over.
func New(be backend.Backend, opts ...Option) *Engine {
	o := options{clock: clock.Real{}, codec: hostkit.JSON, log: slog.New(slog.NewJSONHandler(os.Stderr, nil))}
	for _, op := range opts {
		if op != nil {
			op.engineOpt(&o)
		}
	}
	o.fill()
	if o.node == "" {
		o.node = "node-" + journal.NewInstanceID()
	}
	return &Engine{be: be, opt: o, wake: newWaker()}
}

// Sealed implements workflow.Host.
func (e *Engine) Sealed(seal.Token) {}

// Backend is the backend the engine runs on.
func (e *Engine) Backend() backend.Backend { return e.be }

// Has reports whether the backend has an ability.
func (e *Engine) Has(c backend.Capability) bool { return backend.Has(e.be, c) }

// Features is what the engine's backend offers the author of a flow
// (backend.Features).
func (e *Engine) Features() journal.Features { return backend.Features(e.be) }

// need refuses an operation the backend cannot do.
func (e *Engine) need(c backend.Capability) error {
	if e.Has(c) {
		return nil
	}
	return backend.Unsupported(c)
}

// Serves reports whether a body registered with this engine runs a run of the
// flow pinned to pin: one of that version, or one that upgrades from it.
func (e *Engine) Serves(flow string, pin int) bool {
	_, ok := e.bodies.serving(flow, pin)
	return ok
}

// now is the backend's clock.
func (e *Engine) now(ctx context.Context) (time.Time, error) {
	t, err := call(ctx, e, "Now", e.be.Now)
	if err != nil {
		return time.Time{}, fmt.Errorf("the backend's clock: %w", err)
	}
	return t, nil
}

// logf writes one line of the engine's log.
func (e *Engine) logf(level slog.Level, msg string, args ...any) {
	e.opt.log.Log(context.Background(), level, msg, args...)
}
