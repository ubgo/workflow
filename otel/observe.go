package otel

import (
	"context"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Observer returns the host Observer. From the run status events it makes
// one span per pass of a run, kept by Observed.Pass: opened on the pass's
// running notice, ended on the one notice that ends that pass
// (Observed.Left), on time, with the status the pass settled or how it left
// without one (workflow.run.left). It counts run status changes and run ends (MetricRunStatus, MetricRunEnds), and saved
// call records with the duration of finished calls (MetricCallRecords,
// MetricCallDuration). A host shows each thing at most once, so after a crash
// the counts can be short by one, and no notice is counted twice. It never
// blocks.
func (i *Instrumentation) Observer() workflow.Observer {
	return func(o workflow.Observed) {
		if o.Status == "" && o.Left == "" {
			i.record(o)
			return
		}
		i.runSpan(o)
		if o.Status == "" {
			return
		}
		ctx := context.Background()
		set := metric.WithAttributes(attribute.String(AttrFlow, o.Flow), attribute.String(AttrRunStatus, string(o.Status)))
		i.runStatus.Add(ctx, 1, set)
		if o.Status.Stopped() {
			i.runEnds.Add(ctx, 1, set)
		}
	}
}

// runSpan opens or ends the span of the notice's pass. A status a pass shows
// without ending (RunInline's continued) is an event on its span. A notice no
// pass sent (a run created, an operator's call) has no pass id and touches no
// span: which of the run's passes it met, if any, is not known.
func (i *Instrumentation) runSpan(o workflow.Observed) {
	if o.Pass == "" {
		return
	}
	now := i.cfg.clock.Now()
	switch {
	case o.Left != "":
		if span := i.runs.end(o.Pass); span != nil {
			endRun(span, o, now)
		}
		return
	case o.Status != journal.RunRunning:
		if span := i.runs.span(o.Pass); span != nil {
			span.AddEvent(EventRunStatus, trace.WithTimestamp(now), trace.WithAttributes(attribute.String(AttrRunStatus, string(o.Status))))
		}
		return
	}
	_, span := i.tracer.Start(context.Background(), i.cfg.runSpanName(o), trace.WithTimestamp(now), trace.WithAttributes(
		attribute.String(AttrRun, string(o.Run)),
		attribute.String(AttrFlow, o.Flow),
		attribute.Int(AttrFlowVersion, o.Version),
		attribute.Int(AttrRunGeneration, o.Generation),
		attribute.Int(AttrRunAttempt, o.Attempt),
	))
	// a pass pushed out of the full table: it ends as lost, at its last activity
	for _, l := range i.runs.start(o.Pass, span, now) {
		endLost(l)
	}
}

// endRun ends a pass's span on the notice that ends the pass: how it left,
// and the status it settled. A failed or changed run's span records its error
// as saved, never the live one, with the failed call's key and the codes.
func endRun(span trace.Span, o workflow.Observed, now time.Time) {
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
		span.RecordError(o.Err)
		span.SetStatus(codes.Error, firstLine(o.Err))
	}
	span.End(trace.WithTimestamp(now))
}

// record counts a saved call record that ends a try or a call.
func (i *Instrumentation) record(o workflow.Observed) {
	r := o.Record
	if !counted(r) {
		return
	}
	attrs := []attribute.KeyValue{attribute.String(AttrFlow, o.Flow), attribute.String(AttrCallKind, string(r.Kind)), attribute.String(AttrCallStatus, string(r.Status))}
	if metricAction(r.Kind, r.Action) {
		attrs = append(attrs, attribute.String(AttrCallAction, r.Action))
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
