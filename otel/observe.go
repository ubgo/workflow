package otel

import (
	"context"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Observer returns the host Observer. From the run status events it makes
// one span per pass of a run, kept by Observed.Pass: opened on the pass's
// running notice, ended on the one notice that ends that pass
// (Observed.Left), on time, with the status the pass settled or how it left
// without one (workflow.run.left). It counts run status changes and run ends
// (MetricRunStatus, MetricRunEnds), and saved call records with the duration
// of finished calls (MetricCallRecords, MetricCallDuration). A host shows each
// thing at most once, so after a crash the counts can be short by one, and no
// notice is counted twice. It never blocks, and a panic in code the app
// supplied (a span name function, a clock, a provider) never leaves it.
func (i *Instrumentation) Observer() workflow.Observer {
	return func(o workflow.Observed) {
		if o.Status == "" && o.Left == "" {
			guarded(func() { i.record(o) })
			return
		}
		if i.tracer != nil && o.Pass != "" {
			guarded(func() { i.runSpan(o) })
		}
		if o.Status != "" {
			guarded(func() { i.status(o) })
		}
	}
}

// status counts a change of a run's status, and the run's end.
func (i *Instrumentation) status(o workflow.Observed) {
	ctx := context.Background()
	set := metric.WithAttributes(attribute.String(AttrFlow, o.Flow), attribute.String(AttrRunStatus, string(o.Status)))
	i.runStatus.Add(ctx, 1, set)
	if o.Status.Stopped() {
		i.runEnds.Add(ctx, 1, set)
	}
}

// runSpan opens or ends the span of the notice's pass. A status a pass shows
// without ending (continued, for ContinueAsNew) is an event on its span. A
// notice no pass sent (a run created, an operator's call, a change another
// run's write made) has no pass id and never gets here: which of the run's
// passes it met, if any, is not known.
func (i *Instrumentation) runSpan(o workflow.Observed) {
	now := i.now()
	switch {
	case o.Left != "":
		if span := i.runs.end(o.Pass); span != nil {
			i.endRun(span, o, now)
		}
		return
	case o.Status != journal.RunRunning:
		if span := i.runs.span(o.Pass); span != nil {
			span.AddEvent(EventRunStatus, trace.WithTimestamp(now), trace.WithAttributes(attribute.String(AttrRunStatus, string(o.Status))))
		}
		return
	}
	name := or(RunSpanName(o), func() string { return i.cfg.runSpanName(o) })
	_, span := i.tracer.Start(context.Background(), name, trace.WithTimestamp(now), trace.WithAttributes(
		attribute.String(AttrRun, string(o.Run)),
		attribute.String(AttrFlow, o.Flow),
		attribute.Int(AttrFlowVersion, o.Version),
		attribute.Int(AttrRunGeneration, o.Generation),
		attribute.Int(AttrRunAttempt, o.Attempt),
	))
	if !made(span, trace.SpanContext{}) {
		return
	}
	// a pass pushed out of the full table: it ends as lost, at its last activity
	for _, l := range i.runs.start(o.Pass, span, now) {
		endLost(l)
	}
}

// endRun ends a pass's span on the notice that ends the pass: how it left,
// and the status it settled. A failed or changed run's span is marked
// Error, with the failed call's key and the codes.
func (i *Instrumentation) endRun(span trace.Span, o workflow.Observed, now time.Time) {
	defer span.End(trace.WithTimestamp(now))
	span.SetAttributes(attribute.String(AttrRunLeft, string(o.Left)))
	if o.Status != "" {
		span.SetAttributes(attribute.String(AttrRunStatus, string(o.Status)))
	}
	if o.Call != "" {
		span.SetAttributes(attribute.String(AttrErrorCall, o.Call))
	}
	if o.Code != "" {
		span.SetAttributes(attribute.String(AttrErrorCode, o.Code))
	}
	if o.Err != nil && (o.Status == journal.RunFailed || o.Status == journal.RunChanged) {
		i.recordError(span, o.Err, now, true)
	}
}

// record counts a saved call record that ends a try or a call.
func (i *Instrumentation) record(o workflow.Observed) {
	r := o.Record
	if !counted(r) {
		return
	}
	attrs := []attribute.KeyValue{
		attribute.String(AttrFlow, o.Flow),
		attribute.String(AttrCallKind, string(r.Kind)),
		attribute.String(AttrCallStatus, string(r.Status)),
	}
	if metricAction(r.Kind, r.Action) {
		attrs = append(attrs, attribute.String(AttrCallAction, recordAction(r)))
	}
	ctx := context.Background()
	set := metric.WithAttributes(attrs...)
	i.records.Add(ctx, 1, set)
	if r.Finished() && !r.Started.IsZero() && !r.Ended.Before(r.Started) {
		i.callDur.Record(ctx, r.Ended.Sub(r.Started).Seconds(), set)
	}
}

// metricAction reports whether a call's action may be a metric attribute. A
// Wait's or a Select's action is the signal name the author chose, which can
// be built from data, so it would make a dimension without bound: it is left
// off every metric. A Do's action and a child's flow are the author's code
// names, a bounded set.
func metricAction(k journal.Kind, action string) bool {
	return action != "" && k != journal.KindWait && k != journal.KindSelect
}

// recordAction is a record's action as an attribute. A Call's or a Spawn's
// record keeps the child's flow and, after a space, the options that change
// what the call means ("bill detach"); a flow name has no space (the core's
// id rules), so the flow is what comes before the first one.
func recordAction(r journal.Record) string {
	if r.Kind != journal.KindCall && r.Kind != journal.KindSpawn {
		return r.Action
	}
	flow, _, _ := strings.Cut(r.Action, " ")
	return flow
}

// counted reports whether a saved record ends a try or a call: an Event's
// line and a kept signal are neither, and a running or waiting record ends
// nothing yet.
func counted(r journal.Record) bool {
	if r.Kind == journal.KindEvent || r.Kind == journal.KindSignal {
		return false
	}
	switch r.Status {
	case journal.StatusDone, journal.StatusFailed, journal.StatusRetry, journal.StatusSnooze:
		return true
	}
	return false
}
