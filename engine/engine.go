package engine

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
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

// Engine starts runs and, with a Worker, runs them, over a Backend that stores
// them. It is a workflow.Host, so every start and signal of a flow takes it. One
// Engine serves any number of workers, and all its methods may be called from
// several goroutines. Make it with New.
//
// A method that changes something refuses a flow's own Ctx with ErrMisuse: it is not a
// saved call, so every pass would make it again. Call it inside a Run. The body of a
// plain job may call it.
type Engine struct {
	be     backend.Backend
	opt    options
	bodies bodies // every body a worker of this engine registered
	wake   *waker
	// moves counts what may make work due: a claim or a tick that found some,
	// and each pass that ended (Idle).
	moves atomic.Uint64
	// rest is time.After, for Idle: real time, since a test's clock may stand still.
	// A test of Idle puts its own here.
	rest func(time.Duration) <-chan time.Time
	mu   sync.Mutex
	// workers are the engine's workers, for Idle; mu guards them, and ear.
	workers []*Worker
	ear     ear
	// unopened are the lines of Info about a progress that does not open.
	unopened seldom
}

// New makes an engine over a backend, such as one of package memory or of the
// module sqlstore. It starts nothing: no goroutine runs before Worker.Start. A
// nil option is skipped.
func New(be backend.Backend, opts ...Option) *Engine {
	o := options{clock: clock.Real{}, codec: hostkit.JSON, log: slog.Default()}
	for _, op := range opts {
		if op != nil {
			op.engineOpt(&o)
		}
	}
	o.fill()
	if o.node == "" {
		o.node = "node-" + journal.NewInstanceID()
	}
	o.codec = boundCodec(o.codec, o.lease)
	return &Engine{be: be, opt: o, wake: newWaker(), rest: time.After}
}

// Sealed keeps types outside this module from being a workflow.Host. An app
// never calls it.
func (e *Engine) Sealed(seal.Token) {}

// Backend returns the backend given to New, for the functions of packages
// engine/history, engine/limits and engine/versions.
func (e *Engine) Backend() backend.Backend { return e.be }

// OpenPayload returns the plain JSON of b, a payload read from a history, which the
// codec of that name wrote; info says whose it is, as in journal.CodecInfo. It
// opens what the codec of this engine can, and is for a library that reads
// histories, such as package update. The error is that of the codec, when the
// payload does not open or a key is missing.
func (e *Engine) OpenPayload(ctx context.Context, codec string, info journal.CodecInfo, b []byte) ([]byte, error) {
	return hostkit.Open(ctx, e.opt.codec, codec, info, b)
}

// Has reports whether the backend has an optional ability. Ask it before an
// operation that needs one, such as a button on an admin page; the operation
// itself returns ErrUnsupported when the ability is missing.
func (e *Engine) Has(c backend.Capability) bool { return backend.Has(e.be, c) }

// Features lists what this engine's backend offers to the author of a flow, such
// as schedules. Give it to workflowtest.Requires, which says whether your flows
// need more than that.
func (e *Engine) Features() journal.Features { return backend.Features(e.be) }

// Serves reports whether a body registered with this engine can run a run of the
// flow that is pinned to version pin: a body of that version, or one that
// upgrades from it. It knows nothing of other processes; Versions does.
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

// logf writes one line of the engine's log. A handler that panics loses the line: it
// must not end a worker, and there is nowhere to say so. A line about a panic ends with
// where it came from, as "stack".
func (e *Engine) logf(level slog.Level, msg string, args ...any) {
	_ = guard("the log handler", func() error { args = withStack(args); return nil }) // an error's own methods may panic
	_ = guard("the log handler", func() error { e.opt.log.Log(context.Background(), level, msg, args...); return nil })
}

// withStack is args with the stack of the first panic in it, which reads as its value.
func withStack(args []any) []any {
	out := slices.Clone(args)
	var stack []byte
	for i, a := range args {
		if stack == nil {
			stack = stackOf(a)
		}
		if r, isOurs := a.(*raised); isOurs {
			out[i] = r.v
		}
	}
	if stack != nil { // one that ended its goroutine has none
		out = append(out, "stack", string(stack))
	}
	return out
}

// bodies are the flow bodies a program registered, by flow and version. It has
// a lock of its own.
type bodies struct {
	mu sync.Mutex
	m  map[string]map[int]workflow.Definition
}

// versionOf is a body's version: one defined without Version is version 1.
func versionOf(d workflow.Definition) int { return max(d.Version(), 1) }

// add keeps a body, in place of one of the same flow and version.
func (b *bodies) add(d workflow.Definition) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.m == nil {
		b.m = map[string]map[int]workflow.Definition{}
	}
	if b.m[d.Name()] == nil {
		b.m[d.Name()] = map[int]workflow.Definition{}
	}
	b.m[d.Name()][versionOf(d)] = d
}

// exact is the body of this very version.
func (b *bodies) exact(flow string, version int) (workflow.Definition, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d, ok := b.m[flow][version]
	return d, ok
}

// serving is the body that runs a run pinned to pin: the one a claim names
// (backend.ServedFlow.Body).
func (b *bodies) serving(flow string, pin int) (workflow.Definition, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var f backend.ServedFlow
	for v, d := range b.m[flow] {
		f.Versions = append(f.Versions, backend.ServedVersion{Version: v, UpgradeFrom: d.UpgradeFrom()})
	}
	v, ok := f.Body(pin)
	return b.m[flow][v], ok
}

// newest is the body of the flow's highest version, and that version; 0: none
// is registered.
func (b *bodies) newest(flow string) (workflow.Definition, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for v := range b.m[flow] {
		n = max(n, v)
	}
	return b.m[flow][n], n
}

// toCheck is the body that checks a payload made outside a pass: the one that
// serves version, else the newest.
func (b *bodies) toCheck(flow string, version int) (workflow.Definition, bool) {
	if version > 0 {
		if d, ok := b.serving(flow, version); ok {
			return d, true
		}
	}
	d, n := b.newest(flow)
	return d, n > 0
}

// flows are the names of the flows, sorted.
func (b *bodies) flows() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Sorted(maps.Keys(b.m))
}

// versions are the bodies of one flow by version, the caller's to keep.
func (b *bodies) versions(flow string) map[int]workflow.Definition {
	b.mu.Lock()
	defer b.mu.Unlock()
	return maps.Clone(b.m[flow])
}
