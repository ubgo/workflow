// Package otel adds OpenTelemetry tracing and metrics to flows, as one
// workflow.Observer and one set of workflow.Hooks:
//
//	inst, err := otel.New(otel.WithTracerProvider(tp), otel.WithMeterProvider(mp))
//	eng := engine.New(be, engine.Observe(inst.Observer()), engine.Hook(inst.Hooks()))
//
// RunInline takes them as workflow.Observe(inst.Observer()) and
// workflow.Hook(inst.Hooks()).
//
// # Providers
//
// The providers are injected. No global is read: without WithTracerProvider
// no span is made, and without WithMeterProvider nothing is measured.
//
// # Spans
//
// The Observer makes one span per pass of a run, from the run's status
// events: it opens on the running notice and ends, on time, on the one
// notice that ends the pass (Observed.Left). The span is named by
// RunSpanName ("workflow.flow <flow>") unless WithRunSpanName sets it, and
// carries workflow.run, workflow.flow, workflow.flow.version,
// workflow.run.generation, workflow.run.attempt and, when it ends,
// workflow.run.left (settled, gave back, stopped, lease lost, settle failed)
// and, for a settled pass, workflow.run.status. A status shown during a pass
// that does not end it (an operator's cancel, RunInline's continued) is a
// workflow.run.status event on the span. A failed or
// changed run's span records the run's error and sets the span's status to
// Error, with workflow.error.call (the failed call's key, when a call ended
// the run) and workflow.error.code (the saved codes), read from the notice's
// fields; a cancelled run's span is not an error.
//
// One trace per pass, a stated limit: each pass of a run is the root of its
// own trace, since passes may run in different processes and a span cannot
// be ended by another one. The trace id is never derived from the run id.
// Every run span carries the run id (workflow.run) and the generation
// (workflow.run.generation), so a run's passes are found by searching for
// them.
//
// The Hooks make one span per try of a call that really runs (a Do, a Run),
// a child of the run's span for this pass, found by CallInfo.Run. With no
// run span open in this process (the host was given the Hooks without the
// Observer, or the pass's end notice already came) the try's span is a
// new root, never a child of the span the ctx holds: under the engine that
// is the worker's start span, which would collect every try of every run.
// Give a host both. A result a pass
// reads back from the journal runs no try and makes no span, and a job's
// body has no hook, so its work shows only in the run's span. Names are
// SpanName's ("workflow.do <action>", "workflow.run") unless WithSpanName
// sets them; the call's id is in workflow.call.key, never in a name.
// Attributes: workflow.run, workflow.call.key, workflow.call.kind,
// workflow.call.try, workflow.call.action (a Do's), and when the try ends
// workflow.call.outcome (ok, error, permanent or snooze) and, for a failed
// try, workflow.error.code. A failed try records its error and sets the
// span's status to Error; a snoozed try (CallResult.Snoozed, the core's
// mark) is no error. A span's status holds only the error's first line (a
// panic's saved text holds its stack); the exception event keeps the whole
// saved text.
//
// Errors are only ever the saved form the host gives: Observed.Err and
// CallResult.Err are rebuilt from what the journal keeps, so a sealing
// codec's hidden text never reaches a span. The outcome is read from the
// core's snooze mark and the saved codes, never from the text.
//
// What a span cannot know:
//
//   - An action's panic is a failed try like any error.
//   - A pass whose end notice never comes (the process died, or an
//     Observer before this one panicked) keeps its span open until the
//     run's next pass starts in this process, until 10,000 run spans are
//     open (the oldest first), or until Shutdown; it then ends marked
//     workflow.run.lost, with no workflow.run.status, at the pass's last
//     activity (its start, or the start or end of its last try). When the
//     process stops, call Shutdown after the hosts stopped and before the
//     TracerProvider shuts down; a process that dies without it loses
//     those spans.
//   - An end shown twice with no other status between (the same status,
//     generation and attempt, such as an operator's cancel and then the
//     pass's own cancelled end) ends the span once and is counted once. The
//     marks that tell a repeat are kept for the last 10,000 runs.
//   - Two passes of one run that overlap in one process (a pass whose lease
//     was lost still running while a new pass of the same run starts) end
//     each other's spans: a notice does not say which pass it belongs to,
//     so the run's one open span is the one a notice ends. This holds until
//     the host gives each pass an identity.
//   - A run whose whole-run Timeout passed before a pass began ends with no
//     pass, so it has no run span; it is still counted.
//   - A call with workflow.Timeout ends at the deadline only when its
//     function heeds ctx; its span ends when the core ends the try.
//
// Labels are never recorded unless asked: WithLabels(keys...) or
// WithAllLabels records them on a try's span as workflow.label.<key>, and
// WithTenant(key) records one label as workflow.tenant. A run's span has no
// labels: a status notice carries none. Inputs, outputs and payloads are
// never recorded.
//
// # Metrics
//
// Both histograms use DurationBuckets, 5 ms to an hour. Counters have the
// units {record}, {change} and {run}.
//
//   - workflow.call.try.duration (histogram, seconds): every try the Hooks
//     watch, from Before to After, with workflow.call.kind,
//     workflow.call.action and workflow.call.outcome.
//   - workflow.call.records (counter): every saved record that ends a try or
//     a call (status done, failed, retry or snooze; never an Event's line or
//     a kept signal), with workflow.flow, workflow.call.kind,
//     workflow.call.action (not for a Wait or a Select) and
//     workflow.call.status.
//   - workflow.call.duration (histogram, seconds): every finished call (done
//     or failed), from its first try's start to its end, by the host's
//     clock, with the attributes of workflow.call.records.
//   - workflow.run.status_changes (counter): every change of a run's status
//     the host shows, with workflow.flow and workflow.run.status: the
//     statuses a pass starts in or ends with (running, waiting, queued,
//     done, failed, changed, cancelled). The engine also shows created when
//     a start writes the run; RunInline also shows continued when a
//     generation ends in ContinueAsNew, which the engine does not.
//   - workflow.runs.ended (counter): runs that stopped: done, failed, changed
//     or cancelled, with workflow.flow and workflow.run.status. A failed run
//     that a person resumes and that ends again is counted again.
//
// Run ids, call keys, error codes and labels never become metric
// attributes, nor does a Wait's or a Select's action: that is a signal name
// the author chose, which can be built from data, so it would make a
// dimension without bound. A wait has no try span either, so its signal
// name is recorded nowhere. A host shows an Observer each record and each status change at
// most once, so a crash can leave a count one short; nothing is counted
// twice.
//
// # Trace context from a start to its run
//
// A run's spans are not joined to the span that started it, nor to the
// caller's span under RunInline: a status notice carries no ctx, and the
// core has no place yet that carries a trace context from Start to the
// run's passes.
package otel
