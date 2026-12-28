package otel

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Interceptor returns the host Interceptor: one span per try of a call that
// really runs (a Do, a Run, or a job's whole body), a child of the span the
// call's ctx holds, and one MetricTryDuration sample. A saved result that a
// pass returns runs no try, so it makes no span.
func (i *Instrumentation) Interceptor() workflow.Interceptor {
	return func(ctx context.Context, c workflow.CallInfo, next func(context.Context) error) (err error) {
		start := i.cfg.clock.Now()
		ctx, span := i.tracer.Start(ctx, i.cfg.spanName(c), trace.WithAttributes(i.spanAttrs(c)...))
		returned := false
		defer func() {
			if returned {
				i.endTry(ctx, span, c, outcomeOf(err), err, start)
				return
			}
			// next did not return: a body that panicked, or one that unwound
			// because its pass parked or stopped.
			v := recover()
			if v == nil {
				i.endTry(ctx, span, c, OutcomeUnwound, nil, start)
				return
			}
			i.endTry(ctx, span, c, OutcomePanic, fmt.Errorf("panic: %v", v), start)
			panic(v)
		}()
		err = next(ctx)
		returned = true
		return err
	}
}

// endTry ends a try's span and records its duration.
func (i *Instrumentation) endTry(ctx context.Context, span trace.Span, c workflow.CallInfo, o Outcome, err error, start time.Time) {
	span.SetAttributes(attribute.String(AttrCallOutcome, string(o)))
	switch o {
	case OutcomeError, OutcomePermanent, OutcomePanic:
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
	attrs := []attribute.KeyValue{attribute.String(AttrCallKind, string(c.Kind)), attribute.String(AttrCallOutcome, string(o))}
	if c.Action != "" {
		attrs = append(attrs, attribute.String(AttrCallAction, c.Action))
	}
	i.tryDur.Record(context.WithoutCancel(ctx), i.cfg.clock.Now().Sub(start).Seconds(), metric.WithAttributes(attrs...))
}

// spanAttrs are a try's span attributes: the call, and the labels opted in.
func (i *Instrumentation) spanAttrs(c workflow.CallInfo) []attribute.KeyValue {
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
