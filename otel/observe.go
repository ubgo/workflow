package otel

import (
	"context"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Observer returns the host Observer: it counts run status changes and run
// ends (MetricRunStatus, MetricRunEnds), and saved call records with the
// duration of finished calls (MetricCallRecords, MetricCallDuration). A host
// shows each thing at most once, so after a crash the counts can be short by
// one; they never count a thing twice. It never blocks.
func (i *Instrumentation) Observer() workflow.Observer {
	return func(o workflow.Observed) {
		ctx := context.Background()
		if o.Status != "" {
			set := metric.WithAttributes(attribute.String(AttrFlow, o.Flow), attribute.String(AttrRunStatus, string(o.Status)))
			i.runStatus.Add(ctx, 1, set)
			if o.Status.Stopped() {
				i.runEnds.Add(ctx, 1, set)
			}
			return
		}
		r := o.Record
		if !counted(r) {
			return
		}
		attrs := []attribute.KeyValue{attribute.String(AttrFlow, o.Flow), attribute.String(AttrCallKind, string(r.Kind)), attribute.String(AttrCallStatus, string(r.Status))}
		if r.Action != "" {
			attrs = append(attrs, attribute.String(AttrCallAction, r.Action))
		}
		set := metric.WithAttributes(attrs...)
		i.records.Add(ctx, 1, set)
		if r.Finished() && !r.Started.IsZero() && !r.Ended.Before(r.Started) {
			i.callDur.Record(ctx, r.Ended.Sub(r.Started).Seconds(), set)
		}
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
