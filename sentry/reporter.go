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

// ErrStarted is Start's refusal while another Start of the same Reporter runs.
var ErrStarted = errors.New("sentry: the reporter is already started")

// Reporter sends failures to Sentry. Its Observer only queues them; Start
// sends them. It is safe for concurrent use.
type Reporter struct {
	hub     *sentrygo.Hub
	cfg     config
	queue   chan queued
	dropped atomic.Int64
	running atomic.Bool

	qmu  sync.Mutex // numbers a failure as it is put on the queue, so none is taken before it has its number
	last int64      // the number of the last failure put on the queue
	ends recentEnds // the run ends queued lately, so a notice the host sends twice is sent once

	mu       sync.Mutex
	done     int64          // every failure numbered up to done is handed on
	ahead    map[int64]bool // failures handed on past done, by number: several senders finish out of order
	progress chan struct{}  // closed and replaced when done grows or Start stops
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
	return &Reporter{hub: hub, cfg: cfg, queue: make(chan queued, cfg.queue), ahead: map[int64]bool{}, progress: make(chan struct{})}, nil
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
	r.qmu.Lock()
	defer r.qmu.Unlock()
	end := endOf(f)
	if f.What == WhatRun && r.ends.has(end) {
		return // the host told this end twice
	}
	select {
	case r.queue <- queued{f: f, n: r.last + 1}:
		r.last++
		if f.What == WhatRun {
			r.ends.add(end)
		}
	default:
		r.dropped.Add(1)
	}
}

// Dropped is how many failures were dropped: the queue was full, or the hub
// had no client when the failure came to be sent.
func (r *Reporter) Dropped() int64 { return r.dropped.Load() }

// Start sends queued failures until ctx ends. Then it sends the failures
// queued before that moment, so none queued during shutdown is lost, and
// returns nil; a failure queued later stays on the queue for a Flush or the
// next Start. Sends do not stop for ctx, the one in flight when it ends
// included; each label read keeps its own timeout. To bound shutdown, call
// Flush with a deadline before ending ctx.
func (r *Reporter) Start(ctx context.Context) error {
	if !r.running.CompareAndSwap(false, true) {
		return ErrStarted
	}
	defer func() {
		r.running.Store(false)
		r.wake(0)
	}()
	sends := context.WithoutCancel(ctx)
	for {
		if ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case q := <-r.queue:
				r.handle(sends, q)
				continue
			}
		}
		r.drain(sends, r.lastQueued())
		return nil
	}
}

// Flush waits until every failure queued before it is handed to sentry-go,
// then flushes the client. With no Start running it sends them itself, under
// ctx. It reports false when ctx ended first, and never takes a queue slot.
// A Flush whose ctx has already ended sends nothing; one whose deadline
// passes while it sends finishes that one event, then returns false. While a
// Flush and a Start both send, failures may reach Sentry out of order.
func (r *Reporter) Flush(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	target := r.lastQueued()
	for {
		r.mu.Lock()
		done, ch := r.done >= target, r.progress
		r.mu.Unlock()
		if done {
			break
		}
		if !r.running.Load() {
			r.drain(ctx, target)
		}
		// Another Flush or a Start may hold the last items: wait for them
		// rather than spin. Each handled item closes ch.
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

// lastQueued is the number of the last failure put on the queue.
func (r *Reporter) lastQueued() int64 {
	r.qmu.Lock()
	defer r.qmu.Unlock()
	return r.last
}

// drain sends from the queue until it has sent failure upto or one after it,
// the queue is empty, or ctx ends: failures queued after the caller's moment
// never keep it busy.
func (r *Reporter) drain(ctx context.Context, upto int64) {
	for ctx.Err() == nil {
		select {
		case q := <-r.queue:
			r.handle(ctx, q)
			if q.n >= upto {
				return
			}
		default:
			return
		}
	}
}

// queued is one failure on the queue, with its number.
type queued struct {
	f Failure
	n int64
}

// handle sends q and marks it handed on.
func (r *Reporter) handle(ctx context.Context, q queued) {
	defer r.wake(q.n) // even when the send leaves by runtime.Goexit, so no Flush waits for ever
	r.send(ctx, q.f)
}

// wake marks failure n handed on (0: none), moves done past every failure
// handed on in a row, and tells every waiting Flush.
func (r *Reporter) wake(n int64) {
	r.mu.Lock()
	if n > 0 {
		r.ahead[n] = true
	}
	for r.ahead[r.done+1] {
		delete(r.ahead, r.done+1)
		r.done++
	}
	close(r.progress)
	r.progress = make(chan struct{})
	r.mu.Unlock()
}

// maxEnds is how many run ends a Reporter remembers to send each once: a
// host that tells one end twice tells it again soon after, never thousands
// of ends later.
const maxEnds = 4096

// runEnd is one end of one run: the same run, instance, generation, attempt
// and status are one end, however often the host tells it.
type runEnd struct {
	run                 workflow.RunID
	instance, status    string
	generation, attempt int
}

func endOf(f Failure) runEnd {
	return runEnd{run: f.Run, instance: f.Instance, status: f.Status, generation: f.Generation, attempt: f.Attempt}
}

// recentEnds is the last maxEnds run ends, oldest forgotten first.
type recentEnds struct {
	seen map[runEnd]bool
	ring []runEnd
	next int
}

func (e *recentEnds) has(k runEnd) bool { return e.seen[k] }

func (e *recentEnds) add(k runEnd) {
	if e.seen == nil {
		e.seen = map[runEnd]bool{}
	}
	if len(e.ring) < maxEnds {
		e.ring = append(e.ring, k)
	} else {
		delete(e.seen, e.ring[e.next])
		e.ring[e.next] = k
		e.next = (e.next + 1) % maxEnds
	}
	e.seen[k] = true
}
