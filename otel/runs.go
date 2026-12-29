package otel

import (
	"container/list"
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// maxOpen is a floor: the most open pass spans the Instrumentation keeps. A
// pass's span ends on the notice that ends the pass (Observed.Left); one whose
// notice never comes (the process died, or an Observer before this one
// panicked) stays open, and past this many the oldest is ended as lost, so a
// long-lived process never grows without bound.
const maxOpen = 10_000

// openPass is the span of one pass in this process.
type openPass struct {
	pass string
	span trace.Span
	last time.Time // the pass's last activity: its start, or a try's start or end
}

// runSpans are the run spans open in this process, by pass id: two passes of
// one run may overlap (one whose lease was lost runs on while another claims
// the run), so the run's id never names a span. They are listed in the order
// they opened, so the oldest is found and dropped at once.
//
// A pass id no span is open for ("", which a notice no pass sent carries, a
// pass whose running notice was never seen, or one already ended) finds
// nothing: no other pass's span is ever used in its place.
type runSpans struct {
	mu     sync.Mutex
	order  list.List // of *openPass, oldest first
	byPass map[string]*list.Element
}

// start keeps span as the pass's open span, opened at now. It returns the
// oldest span when the table is full, for the caller to end as lost (and the
// span it replaced, should a host show one pass's start twice).
func (r *runSpans) start(pass string, span trace.Span, now time.Time) (out []*openPass) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byPass == nil {
		r.byPass = map[string]*list.Element{}
	}
	if e, ok := r.byPass[pass]; ok {
		out = append(out, r.remove(e))
	}
	if len(r.byPass) >= maxOpen {
		out = append(out, r.remove(r.order.Front()))
	}
	r.byPass[pass] = r.order.PushBack(&openPass{pass: pass, span: span, last: now})
	return out
}

// remove takes e out of the table; the caller holds the lock.
func (r *runSpans) remove(e *list.Element) *openPass {
	o := r.order.Remove(e).(*openPass)
	delete(r.byPass, o.pass)
	return o
}

// end takes the pass's open span out of the table, nil when none is open.
func (r *runSpans) end(pass string) trace.Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.byPass[pass]
	if !ok {
		return nil
	}
	return r.remove(e).span
}

// span is the pass's open span, nil when none is open.
func (r *runSpans) span(pass string) trace.Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.byPass[pass]
	if !ok {
		return nil
	}
	return e.Value.(*openPass).span
}

// touch is the pass's open span, for a try's span to be its child, with its
// last activity moved to now.
func (r *runSpans) touch(pass string, now time.Time) (trace.SpanContext, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.byPass[pass]
	if !ok {
		return trace.SpanContext{}, false
	}
	o := e.Value.(*openPass)
	if now.After(o.last) {
		o.last = now
	}
	return o.span.SpanContext(), true
}

// drain takes every open span out of the table, oldest first.
func (r *runSpans) drain() []*openPass {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*openPass, 0, len(r.byPass))
	for e := r.order.Front(); e != nil; e = r.order.Front() {
		out = append(out, r.remove(e))
	}
	return out
}

// endLost ends a pass's span whose end the host never showed: marked lost,
// with no status, at the pass's last activity, so its length is what this
// process saw of the pass and not the time until it was noticed.
func endLost(o *openPass) {
	guarded(func() {
		o.span.SetAttributes(attribute.Bool(AttrRunLost, true))
		o.span.End(trace.WithTimestamp(o.last))
	})
}

// Shutdown ends every run span still open, each marked lost (workflow.run.lost)
// at its pass's last activity: the passes whose end notice did not come. Call
// it when the process stops, after the hosts stopped and before the
// TracerProvider shuts down. It takes a ctx and returns an error to match the
// providers' Shutdown; neither is used yet. The Instrumentation goes on
// working after it.
func (i *Instrumentation) Shutdown(context.Context) error {
	for _, o := range i.runs.drain() {
		endLost(o)
	}
	return nil
}
