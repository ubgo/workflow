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
// one span per pass of a run: opened when the host shows the run running,
// ended at the next status it shows for that run (waiting, queued, done,
// failed, changed, cancelled, continued). It counts run status changes and
// run ends (MetricRunStatus, MetricRunEnds), and saved call records with the
// duration of finished calls (MetricCallRecords, MetricCallDuration). A host
// shows each thing at most once, so after a crash the counts can be short by
// one; they never count a thing twice. It never blocks.
func (i *Instrumentation) Observer() workflow.Observer {
	return func(o workflow.Observed) {
		if o.Status != "" {
			i.runSpan(o)
			ctx := context.Background()
			set := metric.WithAttributes(attribute.String(AttrFlow, o.Flow), attribute.String(AttrRunStatus, string(o.Status)))
			i.runStatus.Add(ctx, 1, set)
			if o.Status.Stopped() {
				i.runEnds.Add(ctx, 1, set)
			}
			return
		}
		i.record(o)
	}
}

// runSpan opens or ends the span of the run's pass.
func (i *Instrumentation) runSpan(o workflow.Observed) {
	now := i.cfg.clock.Now()
	if o.Status != journal.RunRunning {
		if span := i.runs.end(o.Run); span != nil {
			endRun(span, o, now)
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
	// a pass whose end was never shown here (its run was given back, its lease
	// lost, its settle write failed): it ends as lost, at its last activity
	for _, l := range i.runs.start(o.Run, span, now) {
		endLost(l)
	}
}

// endRun ends a pass's span with the status the host showed. A failed or
// changed run's span records its error as saved, never the live one, with
// the failed call's key and the codes.
func endRun(span trace.Span, o workflow.Observed, now time.Time) {
	span.SetAttributes(attribute.String(AttrRunStatus, string(o.Status)))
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
	if r.Action != "" {
		attrs = append(attrs, attribute.String(AttrCallAction, r.Action))
	}
	ctx := context.Background()
	set := metric.WithAttributes(attrs...)
	i.records.Add(ctx, 1, set)
	if r.Finished() && !r.Started.IsZero() && !r.Ended.Before(r.Started) {
		i.callDur.Record(ctx, r.Ended.Sub(r.Started).Seconds(), set)
	}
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
