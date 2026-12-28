package otel

import (
	"sync"

	"github.com/ubgo/workflow"
	"go.opentelemetry.io/otel/trace"
)

// maxOpenRuns is a floor: the most run spans one Instrumentation keeps open
// at once. A pass whose end the host never shows (it lost its lease, or gave
// its run back) leaves its span open; past this many, the oldest open span is
// ended, with no status, so a long-lived process never grows without bound.
const maxOpenRuns = 10_000

// openRun is the span of one run's pass in this process.
type openRun struct {
	span trace.Span
	seq  uint64 // the order it was opened in, to find the oldest
}

// runSpans are the run spans open in this process, by run id: one per run,
// since a run has at most one pass at a time.
type runSpans struct {
	mu   sync.Mutex
	open map[workflow.RunID]openRun
	seq  uint64
}

// start keeps span as the run's open span. It returns the span it replaced,
// the run's earlier pass whose end was never shown, and the oldest span when
// the table is full; the caller ends both.
func (r *runSpans) start(run workflow.RunID, span trace.Span) (replaced, evicted trace.Span) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.open == nil {
		r.open = map[workflow.RunID]openRun{}
	}
	if old, ok := r.open[run]; ok {
		replaced = old.span
		delete(r.open, run)
	}
	if len(r.open) >= maxOpenRuns {
		var oldest workflow.RunID
		first := true
		for id, o := range r.open {
			if first || o.seq < r.open[oldest].seq {
				oldest, first = id, false
			}
		}
		evicted = r.open[oldest].span
		delete(r.open, oldest)
	}
	r.seq++
	r.open[run] = openRun{span: span, seq: r.seq}
	return replaced, evicted
}

// end takes the run's open span out of the table, nil when none is open.
func (r *runSpans) end(run workflow.RunID) trace.Span {
	r.mu.Lock()
	defer r.mu.Unlock()
	o, ok := r.open[run]
	if !ok {
		return nil
	}
	delete(r.open, run)
	return o.span
}

// spanContext is the run's open span, for a try's span to be its child.
func (r *runSpans) spanContext(run workflow.RunID) (trace.SpanContext, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	o, ok := r.open[run]
	if !ok {
		return trace.SpanContext{}, false
	}
	return o.span.SpanContext(), true
}
