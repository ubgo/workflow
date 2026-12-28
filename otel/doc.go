// Package otel adds OpenTelemetry tracing and metrics to flows, as one
// workflow.Interceptor and one workflow.Observer:
//
//	inst, err := otel.New(otel.WithTracerProvider(tp), otel.WithMeterProvider(mp))
//	eng := engine.New(be, engine.Intercept(inst.Interceptor()), engine.Observe(inst.Observer()))
//
// RunInline takes them as workflow.Intercept(inst.Interceptor()) and
// workflow.Observe(inst.Observer()).
//
// # Providers
//
// The providers are injected. No global is read: without WithTracerProvider
// no span is made, and without WithMeterProvider nothing is measured.
//
// # Spans
//
// The Interceptor opens one span per try of a call that really runs: a Do, a
// Run, or a job's whole body (a flow's first pass, until it saves a call that
// runs or waits, is wrapped as a body too). A result a pass reads back from
// the journal runs no try and makes no span. The span is a child of the span
// the call's ctx holds: inside a body's span on that first pass, inside the
// caller's span under RunInline, else a new trace. Names are SpanName's
// ("workflow.do <action>", "workflow.run <id>", "workflow.body") unless
// WithSpanName sets them.
//
// Attributes: workflow.run, workflow.call.key, workflow.call.kind,
// workflow.call.try, workflow.call.action (a Do's), and workflow.call.outcome
// when the try ends: ok, error, permanent, snooze, unwound or panic. An error,
// a permanent failure and a panic record the error and set the span's status
// to Error. A snooze is not an error, nor is a body that unwound because its
// pass parked, continued as new or stopped: their status stays unset.
//
// Labels are never recorded unless asked: WithLabels(keys...) or
// WithAllLabels records them as workflow.label.<key>, and WithTenant(key)
// records one label as workflow.tenant. Inputs, outputs and saved errors'
// payloads are never recorded.
//
// # Metrics
//
//   - workflow.call.try.duration (histogram, seconds): every try the
//     Interceptor wraps, with workflow.call.kind, workflow.call.action and
//     workflow.call.outcome.
//   - workflow.call.records (counter): every saved record that ends a try or
//     a call (status done, failed, retry or snooze; never an Event's line or
//     a kept signal), with workflow.flow, workflow.call.kind,
//     workflow.call.action and workflow.call.status.
//   - workflow.call.duration (histogram, seconds): every finished call (done
//     or failed), from its first try's start to its end, by the host's
//     clock, with the attributes of workflow.call.records.
//   - workflow.run.status_changes (counter): every change of a run's status
//     the host shows, with workflow.flow and workflow.run.status (queued,
//     running, waiting, done, failed, changed, cancelled, continued).
//   - workflow.runs.ended (counter): runs that stopped: done, failed, changed
//     or cancelled, with workflow.flow and workflow.run.status. A failed run
//     that a person resumes and that ends again is counted again.
//
// Run ids, call keys and labels never become metric attributes. A host shows
// an Observer each record and each status change at most once, so a crash
// can leave a count one short; nothing is counted twice.
//
// # Trace context from a start to its run
//
// A run's spans are not joined to the span that started it: the core has no
// place yet that carries a trace context from Start to the run's passes.
package otel
