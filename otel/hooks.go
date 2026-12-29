package otel

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Hooks returns the host's call hooks: one span per try of a call that
// really runs (a Do, a Run), and one MetricTryDuration sample. Before starts
// the span as a child of the run's span for the try's own pass (the Observer's,
// found by CallInfo.Pass), or as a new root when that pass has no span open
// here, never under another pass of the run; After
// ends it. A saved result that a pass returns runs no try, so it
// makes no span. Give a host both: engine.Hook(inst.Hooks()) and
// engine.Observe(inst.Observer()).
func (i *Instrumentation) Hooks() workflow.Hooks {
	return workflow.Hooks{Before: i.before, After: i.after}
}

// tryKey finds this instrumentation's try in the ctx After gets. It holds the
// instrumentation, so two of them on one host never end each other's spans.
type tryKey struct{ i *Instrumentation }

// try is one watched try: its span and when it started.
type try struct {
	span  trace.Span
	start time.Time
}

func (i *Instrumentation) before(ctx context.Context, c workflow.CallInfo) context.Context {
	start := i.cfg.clock.Now()
	opts := []trace.SpanStartOption{trace.WithTimestamp(start), trace.WithAttributes(i.callAttrs(c)...)}
	parent := ctx
	if sc, ok := i.runs.touch(c.Pass, start); ok {
		parent = trace.ContextWithSpanContext(ctx, sc)
	} else {
		// no span open here for this pass: a new root, never a child of whatever span
		// the ctx holds (a worker's start span would collect every try)
		opts = append(opts, trace.WithNewRoot())
	}
	ctx, span := i.tracer.Start(parent, i.cfg.spanName(c), opts...)
	return context.WithValue(ctx, tryKey{i}, &try{span: span, start: start})
}

func (i *Instrumentation) after(ctx context.Context, c workflow.CallInfo, r workflow.CallResult) {
	t, ok := ctx.Value(tryKey{i}).(*try)
	if !ok {
		return
	}
	end := i.cfg.clock.Now()
	i.runs.touch(c.Pass, end)
	o := outcomeOf(r)
	t.span.SetAttributes(attribute.String(AttrCallOutcome, string(o)))
	if r.Err != nil && o != OutcomeSnooze { // a snooze is no failure
		if code := savedCode(r.Err); code != "" {
			t.span.SetAttributes(attribute.String(AttrErrorCode, code))
		}
		// r.Err is the saved form, never the live error: its text is what the
		// journal keeps, which leaves out what a sealing codec hides.
		t.span.RecordError(r.Err)
		t.span.SetStatus(codes.Error, firstLine(r.Err))
	}
	t.span.End(trace.WithTimestamp(end))
	attrs := []attribute.KeyValue{attribute.String(AttrCallKind, string(c.Kind)), attribute.String(AttrCallOutcome, string(o))}
	if metricAction(c.Kind, c.Action) {
		attrs = append(attrs, attribute.String(AttrCallAction, c.Action))
	}
	i.tryDur.Record(context.WithoutCancel(ctx), end.Sub(t.start).Seconds(), metric.WithAttributes(attrs...))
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
