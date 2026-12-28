package otel

import (
	"container/list"
	"context"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// maxOpenRuns is a floor: the most run spans one Instrumentation keeps open
// at once. A pass whose end the host never shows (it gave its run back, lost
// its lease, or its settle write failed) leaves its span open; past this
// many, the oldest open span is ended as lost, so a long-lived process never
// grows without bound.
const maxOpenRuns = 10_000

// openRun is the span of one run's pass in this process.
type openRun struct {
	run  workflow.RunID
	span trace.Span
	last time.Time // the pass's last activity: its start, or a try's start or end
}

// runSpans are the run spans open in this process, by run id (a run has at
// most one pass at a time), in a list ordered by when they opened, so the
// oldest is found at once.
type runSpans struct {
	mu    sync.Mutex
	order list.List // of *openRun, oldest first
	open  map[workflow.RunID]*list.Element
}

// start keeps span as the run's open span, opened at now. It returns the
// span it replaced (the run's earlier pass, whose end was never shown) and
// the oldest span when the table is full, for the caller to end as lost.
func (r *runSpans) start(run workflow.RunID, span trace.Span, now time.Time) (lost []openRun) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.open == nil {
		r.open = map[workflow.RunID]*list.Element{}
	}
	if e, ok := r.open[run]; ok {
		lost = append(lost, *r.remove(e))
	}
	if len(r.open) >= maxOpenRuns {
		lost = append(lost, *r.remove(r.order.Front()))
	}
	r.open[run] = r.order.PushBack(&openRun{run: run, span: span, last: now})
	return lost
}

// remove takes one entry out of the table; the lock is held.
func (r *runSpans) remove(e *list.Element) *openRun {
	o := r.order.Remove(e).(*openRun)
	delete(r.open, o.run)
	return o
}

// end takes the run's open span out of the table, nil when none is open.
func (r *runSpans) end(run workflow.RunID) trace.Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.open[run]
	if !ok {
		return nil
	}
	return r.remove(e).span
}

// touch is the run's open span, for a try's span to be its child, with its
// last activity moved to now.
func (r *runSpans) touch(run workflow.RunID, now time.Time) (trace.SpanContext, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.open[run]
	if !ok {
		return trace.SpanContext{}, false
	}
	o := e.Value.(*openRun)
	if now.After(o.last) {
		o.last = now
	}
	return o.span.SpanContext(), true
}

// drain takes every open span out of the table.
func (r *runSpans) drain() []openRun {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]openRun, 0, len(r.open))
	for e := r.order.Front(); e != nil; e = r.order.Front() {
		out = append(out, *r.remove(e))
	}
	return out
}

// endLost ends a pass's span whose end the host never showed: marked lost,
// with no status, at the pass's last activity, so its length is what this
// process saw of the pass and not the time until it was noticed.
func endLost(o openRun) {
	o.span.SetAttributes(attribute.Bool(AttrRunLost, true))
	o.span.End(trace.WithTimestamp(o.last))
}

// Shutdown ends every run span still open, each marked lost (workflow.run.lost)
// at its pass's last activity. Call it when the process stops, after the
// hosts stopped and before the TracerProvider shuts down, so a pass the host
// never settled is still exported. It takes a ctx and returns an error to
// match the providers' Shutdown; neither is used yet. The Instrumentation goes
// on working after it.
func (i *Instrumentation) Shutdown(context.Context) error {
	for _, o := range i.runs.drain() {
		endLost(o)
	}
	return nil
}
