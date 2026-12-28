package sentry

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
)

// ErrNoHub is New's refusal of a nil hub: this package never falls back to
// sentry-go's global hub.
var ErrNoHub = errors.New("sentry: no hub; build one with sentry.NewHub(client, sentry.NewScope())")

// queueSize is how many failures wait to be sent; one more is dropped and
// counted by Dropped.
const queueSize = 256

// Reporter sends failures to Sentry. Its Observer only queues them; Start
// and Flush send them. It is safe for concurrent use.
type Reporter struct {
	hub     *sentrygo.Hub
	cfg     config
	queue   chan Failure
	dropped atomic.Int64

	mu   sync.Mutex
	busy int           // sends in flight, waited for by Flush
	idle chan struct{} // closed when busy drops to 0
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
	for k := range cfg.keys {
		if !tagKey(k) {
			return nil, fmt.Errorf("%w: %q makes the tag %q", ErrLabelKey, k, TagLabelPrefix+k)
		}
	}
	return &Reporter{hub: hub, cfg: cfg, queue: make(chan Failure, queueSize)}, nil
}

// Observer is the workflow.Observer to give a host: engine.Observe or
// workflow.Observe for RunInline. It never blocks: it queues what it reports,
// or drops and counts it when the queue is full.
func (r *Reporter) Observer() workflow.Observer { return r.observe }

func (r *Reporter) observe(o workflow.Observed) {
	f, ok := r.cfg.failureOf(o)
	if !ok {
		return
	}
	select {
	case r.queue <- f:
	default:
		r.dropped.Add(1)
	}
}

// Dropped is how many failures were dropped: the queue was full, or the hub
// had no client when the failure came to be sent.
func (r *Reporter) Dropped() int64 { return r.dropped.Load() }

// Start sends queued failures until ctx ends, then returns nil. A send
// still running when ctx ends (a stuck transport or BeforeSend) is left
// running. What is still queued waits for Flush or the next Start.
func (r *Reporter) Start(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case f := <-r.queue:
			if ctx.Err() != nil { // both were ready: put it back for a Flush
				r.requeue(f)
				return nil
			}
			r.sendWithin(ctx, f)
		}
	}
}

// requeue puts f back on the queue, or drops and counts it when the queue
// is full.
func (r *Reporter) requeue(f Failure) {
	select {
	case r.queue <- f:
	default:
		r.dropped.Add(1)
	}
}

// sendWithin sends f in a goroutine of its own and waits for it until ctx
// ends, as readLabels does: sentry-go runs the transport and BeforeSend on
// the sending goroutine, and either may block. A send still running then is
// left running, counted in flight for Flush; its label read is bounded by
// WithLabelTimeout only, not by ctx. It reports whether the send finished.
func (r *Reporter) sendWithin(ctx context.Context, f Failure) bool {
	r.mu.Lock()
	if r.busy == 0 {
		r.idle = make(chan struct{})
	}
	r.busy++
	r.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer func() {
			r.mu.Lock()
			if r.busy--; r.busy == 0 {
				close(r.idle)
			}
			r.mu.Unlock()
			close(done) // even on runtime.Goexit
		}()
		r.send(context.WithoutCancel(ctx), f)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

// Flush sends the failures queued when it is called and waits for every
// send in flight (one a Start left running included), until ctx ends, then
// flushes the client. It reports false when ctx ended first; a send still
// running then (a stuck transport or BeforeSend) is left running. On
// shutdown, end Start's ctx, wait for Start to return, then call Flush with
// the caller's ctx.
func (r *Reporter) Flush(ctx context.Context) bool {
loop:
	for n := len(r.queue); n > 0 && ctx.Err() == nil; n-- {
		select {
		case f := <-r.queue:
			r.sendWithin(ctx, f)
		default:
			break loop // a Start took the rest
		}
	}
	r.mu.Lock()
	idle := r.idle
	if r.busy == 0 {
		idle = nil
	}
	r.mu.Unlock()
	if idle != nil {
		select {
		case <-idle:
		case <-ctx.Done():
		}
	}
	if ctx.Err() != nil {
		return false
	}
	if c := r.hub.Client(); c != nil {
		return c.FlushWithContext(ctx)
	}
	return true
}
