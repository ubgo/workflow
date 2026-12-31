package engine

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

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

// Serves reports whether a body registered with this engine runs a run of the
// flow pinned to pin: one of that version, or one that upgrades from it.
func (e *Engine) Serves(flow string, pin int) bool {
	_, ok := e.bodies.serving(flow, pin)
	return ok
}

// need refuses an operation the backend cannot do.
func (e *Engine) need(c backend.Capability) error {
	if e.Has(c) {
		return nil
	}
	return backend.Unsupported(c)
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
