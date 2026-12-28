package sentry

import (
	"context"
	"errors"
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
	queue   chan item
	dropped atomic.Int64
	started atomic.Bool
}

// item is one queued failure, or a Flush's mark.
type item struct {
	f     Failure
	flush chan struct{}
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
	return &Reporter{hub: hub, cfg: cfg, queue: make(chan item, cfg.queue)}, nil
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
	case r.queue <- item{f: f}:
	default:
		r.dropped.Add(1)
	}
}

// Dropped is how many failures were dropped because the queue was full.
func (r *Reporter) Dropped() int64 { return r.dropped.Load() }

// Start sends queued failures until ctx ends, then returns nil. What is still
// queued then stays for a later Start.
func (r *Reporter) Start(ctx context.Context) error {
	if !r.started.CompareAndSwap(false, true) {
		return ErrStarted
	}
	defer r.started.Store(false)
	for {
		select {
		case <-ctx.Done():
			return nil
		case it := <-r.queue:
			if it.flush != nil {
				close(it.flush)
				continue
			}
			r.send(ctx, it.f)
		}
	}
}

// Flush waits until every failure queued before it is handed to sentry-go,
// then flushes the client. It reports false when ctx ended first, as it does
// when no Start runs.
func (r *Reporter) Flush(ctx context.Context) bool {
	mark := make(chan struct{})
	select {
	case r.queue <- item{flush: mark}:
	case <-ctx.Done():
		return false
	}
	select {
	case <-mark:
	case <-ctx.Done():
		return false
	}
	if c := r.hub.Client(); c != nil {
		return c.FlushWithContext(ctx)
	}
	return true
}
