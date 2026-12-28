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
// the span as a child of the run's span for this pass (the Observer's, found
// by CallInfo.Run), or of the span the ctx holds when no run span is open
// here; After ends it. A saved result that a pass returns runs no try, so it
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
	parent := ctx
	if sc, ok := i.runs.spanContext(c.Run); ok {
		parent = trace.ContextWithSpanContext(ctx, sc)
	}
	start := i.cfg.clock.Now()
	ctx, span := i.tracer.Start(parent, i.cfg.spanName(c), trace.WithAttributes(i.callAttrs(c)...))
	return context.WithValue(ctx, tryKey{i}, &try{span: span, start: start})
}

func (i *Instrumentation) after(ctx context.Context, c workflow.CallInfo, r workflow.CallResult) {
	t, ok := ctx.Value(tryKey{i}).(*try)
	if !ok {
		return
	}
	o := outcomeOf(r.Err)
	t.span.SetAttributes(attribute.String(AttrCallOutcome, string(o)))
	if r.Err != nil {
		if code := savedCode(r.Err); code != "" {
			t.span.SetAttributes(attribute.String(AttrErrorCode, code))
		}
		// r.Err is the saved form, never the live error: its text is what the
		// journal keeps, which leaves out what a sealing codec hides.
		t.span.RecordError(r.Err)
		t.span.SetStatus(codes.Error, r.Err.Error())
	}
	t.span.End()
	attrs := []attribute.KeyValue{attribute.String(AttrCallKind, string(c.Kind)), attribute.String(AttrCallOutcome, string(o))}
	if c.Action != "" {
		attrs = append(attrs, attribute.String(AttrCallAction, c.Action))
	}
	i.tryDur.Record(context.WithoutCancel(ctx), i.cfg.clock.Now().Sub(t.start).Seconds(), metric.WithAttributes(attrs...))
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
