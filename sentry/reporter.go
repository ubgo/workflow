package sentry

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	sentrygo "github.com/getsentry/sentry-go"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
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
	if o.Status == workflow.StatusQueued || o.Status == workflow.StatusRunning {
		// The run goes on (a Resume keeps its instance, generation and
		// attempt), so its next end is a new one, not the host telling the
		// last one again.
		r.qmu.Lock()
		r.ends.forget(o.Run)
		r.qmu.Unlock()
		return
	}
	f, ok := r.cfg.failureOf(o)
	if !ok {
		return
	}
	r.qmu.Lock()
	defer r.qmu.Unlock()
	// Only an end a pass settled is deduplicated, the one the host is known
	// to tell twice. Any other end (one with no pass, as a failed admission)
	// is sent every time: a run it ended may be resumed by another process,
	// whose queued notice this Reporter never sees, and a duplicate event
	// costs less than a lost one.
	end, dedupe := endOf(f), f.What == WhatRun && o.Left == journal.PassSettled
	if dedupe && r.ends.has(end) {
		return // the host told this end twice
	}
	select {
	case r.queue <- queued{f: f, n: r.last + 1}:
		r.last++
		if dedupe {
			r.ends.add(end)
		}
	default:
		r.dropped.Add(1)
	}
}

// Dropped is how many failures were dropped: the queue was full, the hub
// had no client when the failure came to be sent, or Start's shutdown drain
// (WithShutdownDrain) ran out of time before sending it.
func (r *Reporter) Dropped() int64 { return r.dropped.Load() }

// Start sends queued failures until ctx ends. Then it sends the failures
// queued before that moment for at most the shutdown drain (WithShutdownDrain,
// 5 seconds by default), and returns nil; a failure queued later stays on the
// queue for a Flush or the next Start. A label read during the drain ends at
// its deadline at the latest. What the drain has not sent when its deadline
// passes is dropped, counted by Dropped and logged once. The send in flight
// when ctx ends is not stopped.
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
		r.shutdown(sends)
		return nil
	}
}

// shutdown sends the failures queued before Start's ctx ended, for at most
// the shutdown drain; what is left when it runs out is dropped and counted.
func (r *Reporter) shutdown(ctx context.Context) {
	upto := r.lastQueued()
	dctx, cancel := context.WithTimeout(ctx, r.cfg.shutdown)
	defer cancel()
	if r.drain(dctx, upto) {
		return
	}
	n := 0
	for left := true; left; {
		select {
		case q := <-r.queue:
			n++
			r.dropped.Add(1)
			r.wake(q.n)
			left = q.n < upto
		default:
			left = false
		}
	}
	if n > 0 {
		r.cfg.logger.Warn("sentry: the shutdown drain ran out of time; failures dropped", "dropped", n, "drain", r.cfg.shutdown)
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
// never keep it busy. It reports false when ctx ended first.
func (r *Reporter) drain(ctx context.Context, upto int64) bool {
	for ctx.Err() == nil {
		select {
		case q := <-r.queue:
			r.handle(ctx, q)
			if q.n >= upto {
				return true
			}
		default:
			return true
		}
	}
	return false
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

// recentEnds is the last maxEnds run ends, oldest forgotten first, with
// the ring slots of each run's ends, so a run's ends are forgotten without a
// walk of the ring when it is queued or running again.
type recentEnds struct {
	seen  map[runEnd]bool
	ring  []endSlot
	next  int
	byRun map[workflow.RunID][]int // the slots each run's remembered ends are in
}

// endSlot is one ring slot; a slot whose end was forgotten is not live.
type endSlot struct {
	k    runEnd
	live bool
}

func (e *recentEnds) has(k runEnd) bool { return e.seen[k] }

func (e *recentEnds) add(k runEnd) {
	if e.seen == nil {
		e.seen, e.byRun = map[runEnd]bool{}, map[workflow.RunID][]int{}
	}
	slot := len(e.ring)
	if slot < maxEnds {
		e.ring = append(e.ring, endSlot{})
	} else {
		slot = e.next
		e.next = (e.next + 1) % maxEnds
		if old := e.ring[slot]; old.live {
			delete(e.seen, old.k)
			e.unindex(old.k.run, slot)
		}
	}
	e.ring[slot] = endSlot{k: k, live: true}
	e.seen[k] = true
	e.byRun[k.run] = append(e.byRun[k.run], slot)
}

// forget drops every remembered end of run.
func (e *recentEnds) forget(run workflow.RunID) {
	for _, slot := range e.byRun[run] {
		delete(e.seen, e.ring[slot].k)
		e.ring[slot] = endSlot{}
	}
	delete(e.byRun, run)
}

// unindex takes slot out of run's slots.
func (e *recentEnds) unindex(run workflow.RunID, slot int) {
	slots := e.byRun[run]
	for i, s := range slots {
		if s == slot {
			slots = append(slots[:i], slots[i+1:]...)
			break
		}
	}
	if len(slots) == 0 {
		delete(e.byRun, run)
		return
	}
	e.byRun[run] = slots
}

// size is how many ends are remembered and how many runs the index holds.
func (e *recentEnds) size() (ends, runs int) { return len(e.seen), len(e.byRun) }
