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
// ("workflow.do <action>", "workflow.run", "workflow.body") unless
// WithSpanName sets them; the call's id is in workflow.call.key, never in a
// name. The flow's name is on no span: the core's CallInfo does not carry it.
//
// Attributes: workflow.run, workflow.call.key, workflow.call.kind,
// workflow.call.try, workflow.call.action (a Do's), and workflow.call.outcome
// when the try ends: ok, error, permanent, snooze, unwound or panic. An error,
// a permanent failure and a panic record the error and set the span's status
// to Error. A snooze is not an error, nor is a body that unwound because its
// pass parked, continued as new or stopped: their status stays unset.
//
// What a span cannot know:
//
//   - A body whose pass stops on a fault (a lost lease, a store error)
//     unwinds the same way as one that parks, so its span says unwound with
//     no error status. The core shows no fault to an Interceptor; the run's
//     status and the workflow.run.status_changes metric tell the two apart.
//   - A call with workflow.Timeout ends at the deadline only when its
//     function heeds ctx. One that ignores ctx runs on, and its span ends
//     when the function returns, with that longer duration and the outcome
//     the core gives the try.
//
// Labels are never recorded unless asked: WithLabels(keys...) or
// WithAllLabels records them as workflow.label.<key>, and WithTenant(key)
// records one label as workflow.tenant. Inputs, outputs and saved errors'
// payloads are never recorded.
//
// # Metrics
//
// Both histograms use DurationBuckets, 5 ms to an hour. Counters have the
// units {record}, {change} and {run}.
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
//     the host shows, with workflow.flow and workflow.run.status: the
//     statuses a pass starts in or ends with (running, waiting, queued,
//     done, failed, changed, cancelled). RunInline also shows continued when
//     a generation ends in ContinueAsNew; the engine does not.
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
