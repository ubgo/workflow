package sentry

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
)

// ErrNoHub is New's refusal of a nil hub: this package never falls back to
// sentry-go's global hub.
var ErrNoHub = errors.New("sentry: no hub; build one with sentry.NewHub(client, sentry.NewScope())")

// ErrStarted is Start's refusal while another Start of the same Reporter runs.
var ErrStarted = errors.New("sentry: the reporter is already started")

// Reporter sends failures to Sentry. Its Observer only queues them; Start
// sends them. It is safe for concurrent use.
type Reporter struct {
	hub     *sentrygo.Hub
	cfg     config
	queue   chan Failure
	dropped atomic.Int64
	running atomic.Bool
	queued  atomic.Int64 // failures put on the queue, ever

	mu       sync.Mutex
	handled  int64         // failures taken off the queue and handed on
	progress chan struct{} // closed and replaced when handled grows or Start stops
}

// New returns a Reporter that sends through hub.
func New(hub *sentrygo.Hub, opts ...Option) (*Reporter, error) {
	if hub == nil {
		return nil, ErrNoHub
	}
	cfg := defaults()
	for _, o := range opts {
		o(&cfg)
	}
	return &Reporter{hub: hub, cfg: cfg, queue: make(chan Failure, cfg.queue), progress: make(chan struct{})}, nil
}

// Observer is the workflow.Observer to give a host: engine.Observe or
// workflow.Observe for RunInline. It never blocks: it queues what it reports,
// or drops it when the queue is full.
func (r *Reporter) Observer() workflow.Observer { return r.observe }

func (r *Reporter) observe(o workflow.Observed) {
	f, ok := r.cfg.failureOf(o)
	if !ok {
		return
	}
	select {
	case r.queue <- f:
		r.queued.Add(1)
	default:
		r.dropped.Add(1)
	}
}

// Dropped is how many failures were dropped because the queue was full.
func (r *Reporter) Dropped() int64 { return r.dropped.Load() }

// Start sends queued failures until ctx ends. Then it sends what is still
// queued, so a failure queued during shutdown is not lost, and returns nil.
// Those last sends do not stop for ctx; each label read keeps its own
// timeout. To bound shutdown, call Flush with a deadline before ending ctx.
func (r *Reporter) Start(ctx context.Context) error {
	if !r.running.CompareAndSwap(false, true) {
		return ErrStarted
	}
	defer func() {
		r.running.Store(false)
		r.wake(0)
	}()
	for {
		select {
		case <-ctx.Done():
			r.drain(context.WithoutCancel(ctx))
			return nil
		case f := <-r.queue:
			r.handle(ctx, f)
		}
	}
}

// Flush waits until every failure queued before it is handed to sentry-go,
// then flushes the client. With no Start running it sends them itself, under
// ctx. It reports false when ctx ended first, and never takes a queue slot.
func (r *Reporter) Flush(ctx context.Context) bool {
	target := r.queued.Load()
	for {
		r.mu.Lock()
		done, ch := r.handled >= target, r.progress
		r.mu.Unlock()
		if done {
			break
		}
		if !r.running.Load() {
			r.drain(ctx)
			if ctx.Err() != nil {
				return false
			}
			continue
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return false
		}
	}
	if c := r.hub.Client(); c != nil {
		return c.FlushWithContext(ctx)
	}
	return true
}

// drain sends what is on the queue now, until it is empty or ctx ends.
func (r *Reporter) drain(ctx context.Context) {
	for ctx.Err() == nil {
		select {
		case f := <-r.queue:
			r.handle(ctx, f)
		default:
			return
		}
	}
}

// handle sends f and counts it as handled.
func (r *Reporter) handle(ctx context.Context, f Failure) {
	r.send(ctx, f)
	r.wake(1)
}

// wake adds n to handled and tells every waiting Flush.
func (r *Reporter) wake(n int64) {
	r.mu.Lock()
	r.handled += n
	close(r.progress)
	r.progress = make(chan struct{})
	r.mu.Unlock()
}
