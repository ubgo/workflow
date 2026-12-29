package otel

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Hooks returns the host's call hooks: one span per try of a call that
// really runs (a Do, a Run), and one MetricTryDuration sample. Before starts
// the span as a child of the run's span for the try's own pass (the
// Observer's, found by CallInfo.Pass), or as a new root when that pass has no
// span open here, never under another pass of the run; After ends it. With no
// tracer provider no span is made and the ctx keeps the span it held. A saved
// result that a pass returns runs no try, so it makes no span. Give a host
// both: engine.Hook(inst.Hooks()) and engine.Observe(inst.Observer()).
func (i *Instrumentation) Hooks() workflow.Hooks {
	return workflow.Hooks{Before: i.before, After: i.after}
}

// tryKey finds this instrumentation's try in the ctx After gets. It holds the
// instrumentation, so two of them on one host never end each other's spans.
type tryKey struct{ i *Instrumentation }

// try is one watched try: when it started, and its span, nil when none was
// made.
type try struct {
	start time.Time
	span  trace.Span
}

func (i *Instrumentation) before(ctx context.Context, c workflow.CallInfo) context.Context {
	t := &try{start: i.now()}
	if i.tracer != nil {
		guarded(func() { ctx = i.startTry(ctx, c, t) })
	}
	return context.WithValue(ctx, tryKey{i}, t)
}

// startTry starts the try's span and returns ctx holding it, or ctx as it was
// when the tracer makes none.
func (i *Instrumentation) startTry(ctx context.Context, c workflow.CallInfo, t *try) context.Context {
	opts := []trace.SpanStartOption{trace.WithTimestamp(t.start), trace.WithAttributes(i.callAttrs(c)...)}
	parent := ctx
	if sc, ok := i.runs.touch(c.Pass, t.start); ok {
		parent = trace.ContextWithSpanContext(ctx, sc)
	} else {
		// no span open here for this pass: a new root, never a child of whatever
		// span the ctx holds (a worker's start span would collect every try)
		opts = append(opts, trace.WithNewRoot())
	}
	name := or(SpanName(c), func() string { return i.cfg.spanName(c) })
	next, span := i.tracer.Start(parent, name, opts...)
	if !made(span, trace.SpanContextFromContext(parent)) {
		return ctx
	}
	t.span = span
	return next
}

func (i *Instrumentation) after(ctx context.Context, c workflow.CallInfo, r workflow.CallResult) {
	t, ok := ctx.Value(tryKey{i}).(*try)
	if !ok {
		return
	}
	end := i.now()
	o := outcomeOf(ctx, r)
	if t.span != nil {
		guarded(func() { i.endTry(t.span, c, r, o, end) })
	}
	guarded(func() {
		attrs := []attribute.KeyValue{attribute.String(AttrCallKind, string(c.Kind)), attribute.String(AttrCallOutcome, string(o))}
		if metricAction(c.Kind, c.Action) {
			attrs = append(attrs, attribute.String(AttrCallAction, c.Action))
		}
		i.tryDur.Record(context.WithoutCancel(ctx), end.Sub(t.start).Seconds(), metric.WithAttributes(attrs...))
	})
}

// endTry ends a try's span with its outcome, and its error when it has one
// that is no snooze. An interrupted try keeps its error as an event only.
func (i *Instrumentation) endTry(span trace.Span, c workflow.CallInfo, r workflow.CallResult, o Outcome, end time.Time) {
	defer span.End(trace.WithTimestamp(end))
	i.runs.touch(c.Pass, end)
	span.SetAttributes(attribute.String(AttrCallOutcome, string(o)))
	if r.Err == nil || o == OutcomeSnooze {
		return
	}
	if code := savedCode(r.Err); code != "" {
		span.SetAttributes(attribute.String(AttrErrorCode, code))
	}
	recordError(span, r.Err, end, o != OutcomeInterrupted)
}

// callAttrs are a try's span attributes: the call, and the labels opted in.
func (i *Instrumentation) callAttrs(c workflow.CallInfo) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String(AttrRun, string(c.Run)),
		attribute.String(AttrCallKey, c.Key),
		attribute.String(AttrCallKind, string(c.Kind)),
		attribute.Int(AttrCallTry, c.Try),
	}
	if c.Action != "" {
		attrs = append(attrs, attribute.String(AttrCallAction, c.Action))
	}
	if v, ok := c.Labels[i.cfg.tenant]; i.cfg.tenant != "" && ok {
		attrs = append(attrs, attribute.String(AttrTenant, v))
	}
	if i.cfg.keep != nil {
		for _, k := range slices.Sorted(maps.Keys(c.Labels)) {
			if i.cfg.keep(k) {
				attrs = append(attrs, attribute.String(AttrLabelPrefix+k, c.Labels[k]))
			}
		}
	}
	return attrs
}
