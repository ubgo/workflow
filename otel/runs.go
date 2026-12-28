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

// maxOpenRuns is a floor: the most runs each of the Instrumentation's two
// tables keeps (open pass spans, and runs whose end was counted). A pass's
// span ends on the notice that ends the pass (Observed.Left); one whose
// notice never comes (the process died, or an Observer before this one
// panicked) stays open, and past this many the oldest is ended as lost, so a
// long-lived process never grows without bound.
const maxOpenRuns = 10_000

// lru is a table by run id, in a list ordered by when each entry was put, so
// the oldest is found and dropped at once. Its lock is runSpans'.
type lru[V any] struct {
	order list.List // of *entry[V], oldest first
	byRun map[workflow.RunID]*list.Element
}

type entry[V any] struct {
	run workflow.RunID
	v   V
}

// put keeps v as run's entry, the newest. It returns the entry it replaced
// and the oldest entry when the table was full.
func (t *lru[V]) put(run workflow.RunID, v V) (out []V) {
	if t.byRun == nil {
		t.byRun = map[workflow.RunID]*list.Element{}
	}
	if old, ok := t.take(run); ok {
		out = append(out, old)
	}
	if len(t.byRun) >= maxOpenRuns {
		out = append(out, t.remove(t.order.Front()))
	}
	t.byRun[run] = t.order.PushBack(&entry[V]{run: run, v: v})
	return out
}

// get is run's entry.
func (t *lru[V]) get(run workflow.RunID) (V, bool) {
	e, ok := t.byRun[run]
	if !ok {
		var zero V
		return zero, false
	}
	return e.Value.(*entry[V]).v, true
}

// take removes run's entry and returns it.
func (t *lru[V]) take(run workflow.RunID) (V, bool) {
	e, ok := t.byRun[run]
	if !ok {
		var zero V
		return zero, false
	}
	return t.remove(e), true
}

func (t *lru[V]) remove(e *list.Element) V {
	en := t.order.Remove(e).(*entry[V])
	delete(t.byRun, en.run)
	return en.v
}

// drain removes every entry, oldest first.
func (t *lru[V]) drain() []V {
	out := make([]V, 0, len(t.byRun))
	for e := t.order.Front(); e != nil; e = t.order.Front() {
		out = append(out, t.remove(e))
	}
	return out
}

// openRun is the span of one run's pass in this process.
type openRun struct {
	span trace.Span
	last time.Time // the pass's last activity: its start, or a try's start or end
}

// endMark is how a run's last counted end was shown, to drop a notice that
// repeats it.
type endMark struct {
	status     workflow.RunStatus
	generation int
	attempt    int
}

// runSpans are the run spans open in this process (a run has at most one
// pass at a time), and the run ends counted since each run's last status
// that was not an end.
type runSpans struct {
	mu    sync.Mutex
	open  lru[*openRun]
	ended lru[endMark]
}

// start keeps span as the run's open span, opened at now. It returns the
// span it replaced (the run's earlier pass, whose end was never shown) and
// the oldest span when the table is full, for the caller to end as lost.
func (r *runSpans) start(run workflow.RunID, span trace.Span, now time.Time) []*openRun {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.open.put(run, &openRun{span: span, last: now})
}

// end takes the run's open span out of the table, nil when none is open.
func (r *runSpans) end(run workflow.RunID) trace.Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	o, ok := r.open.take(run)
	if !ok {
		return nil
	}
	return o.span
}

// span is the run's open span, nil when none is open.
func (r *runSpans) span(run workflow.RunID) trace.Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	o, ok := r.open.get(run)
	if !ok {
		return nil
	}
	return o.span
}

// touch is the run's open span, for a try's span to be its child, with its
// last activity moved to now.
func (r *runSpans) touch(run workflow.RunID, now time.Time) (trace.SpanContext, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	o, ok := r.open.get(run)
	if !ok {
		return trace.SpanContext{}, false
	}
	if now.After(o.last) {
		o.last = now
	}
	return o.span.SpanContext(), true
}

// repeat reports whether a status notice repeats the end last counted for
// its run, with no other status between; it keeps an end as the mark and
// clears the mark on any other status.
func (r *runSpans) repeat(o workflow.Observed) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !o.Status.Stopped() {
		r.ended.take(o.Run)
		return false
	}
	m := endMark{o.Status, o.Generation, o.Attempt}
	if last, ok := r.ended.get(o.Run); ok && last == m {
		return true
	}
	r.ended.put(o.Run, m)
	return false
}

// drain takes every open span out of the table.
func (r *runSpans) drain() []*openRun {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.open.drain()
}

// endLost ends a pass's span whose end the host never showed: marked lost,
// with no status, at the pass's last activity, so its length is what this
// process saw of the pass and not the time until it was noticed.
func endLost(o *openRun) {
	o.span.SetAttributes(attribute.Bool(AttrRunLost, true))
	o.span.End(trace.WithTimestamp(o.last))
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
