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
// no span is made, no pass is kept, and an action's ctx keeps whatever span it
// held (the app's own, or that of another instrumentation on the host);
// without WithMeterProvider nothing is measured. A provider that makes no
// spans (a no-op one) leaves the ctx alone the same way.
//
// A panic in code the app supplied (a span name function, a clock, a
// provider's processors) never reaches the host: the run goes on, and the
// panic is dropped, neither logged nor reported. What is seen instead: a span
// whose name function panicked has its default name (SpanName, RunSpanName), a
// time is the real clock's, and a span or a count the provider itself panicked
// on is missing. Default names where your own were expected mean the name
// function panics.
//
// # Spans
//
// The Observer makes one span per pass of a run, from the run's status
// events: it opens on the pass's running notice and ends, on time, on the one
// notice that ends that pass (Observed.Left). Spans are kept by pass id
// (Observed.Pass), so two passes of one run that overlap in one process (a
// pass whose lease was lost runs on while another claims the run) are two
// spans, each ended by its own notice. The span is named by
// RunSpanName ("workflow.flow <flow>") unless WithRunSpanName sets it, and
// carries workflow.run, workflow.flow, workflow.flow.version,
// workflow.run.generation, workflow.run.attempt and, when it ends,
// workflow.run.left (settled, gave back, stopped, lease lost, settle failed)
// and, for a settled pass, workflow.run.status. workflow.run.status is what the
// store wrote, which a cancel meanwhile may have made another than the pass
// asked for. A status a pass shows without ending (continued, for
// ContinueAsNew) is a workflow.run.status event on its span. A notice no pass
// sent (a run created, an operator's call, a change another run's write made,
// such as a child cancelled with its parent) has no pass id: it is counted
// and touches no span. A failed or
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
// a child of the run's span for the try's own pass, found by CallInfo.Pass.
// With no span open in this process for that pass (the host was given the
// Hooks without the Observer, or the pass's end notice already came) the
// try's span is a new root: never a child of another pass of the run, nor of
// the span the ctx holds, which under the engine is the worker's start span
// and would collect every try of every run. The action's ctx then holds the
// try's span in place of the one it held. Give a host both. A result a pass
// reads back from the journal runs no try and makes no span, and a job's
// body has no hook, so its work shows only in the run's span. Names are
// SpanName's ("workflow.do <action>", "workflow.run") unless WithSpanName
// sets them; the call's id is in workflow.call.key, never in a name.
// Attributes: workflow.run, workflow.call.key, workflow.call.kind,
// workflow.call.try, workflow.call.action (a Do's), and when the try ends
// workflow.call.outcome (ok, error, permanent, snooze or interrupted) and,
// for a failed try, workflow.error.code. A failed try sets the
// span's status to Error; a snoozed try (CallResult.Snoozed, the core's
// mark) is no error, but a snooze past the call's limit (too many, or past its
// policy's Until) fails the call, so its try is an error. A try that
// failed after its pass was stopped (the host stops, the run was cancelled or
// timed out, the lease was lost) is interrupted: the core saves none of it (but
// see below), so its span has no Error status.
//
// The text of an error is never recorded unless asked: it may quote the input
// or a payload, and a panic's holds its stack. WithErrorText records it: the
// status's description is then its first line, and an exception event keeps
// the whole, on an interrupted try too. Without it a failed span has its
// status, its codes and, on a run's, the failed call's key.
//
// Errors are only ever the saved form the host gives: Observed.Err and
// CallResult.Err are rebuilt from what the journal keeps, so a sealing
// codec's hidden text never reaches a span. The outcome is read from the
// core's snooze mark, the saved codes and whether the pass's ctx has ended,
// never from the text.
//
// What a span cannot know:
//
//   - An action's panic is a failed try like any error.
//   - A try cut short because its pass gives the run back while its ctx is
//     live (a store error, a panic in the host's own code) is an error here,
//     though the core saves none of it: nothing a hook gets tells it apart.
//   - A try whose result does not encode after its pass was stopped is
//     interrupted here, though the core saves the call as failed: a hook gets
//     the same error and the same ended ctx as for a try that is not saved.
//     The call's record is still counted, as failed.
//   - A pass whose end notice never comes (the process died, or an
//     Observer before this one panicked) keeps its span open until 10,000
//     run spans are open (the oldest first) or until Shutdown; the run's
//     next pass does not end it, since the two may overlap. It then ends marked
//     workflow.run.lost, with no workflow.run.status, at the pass's last
//     activity (its start, or the start or end of its last try). When the
//     process stops, call Shutdown after the hosts stopped and before the
//     TracerProvider shuts down; a process that dies without it loses
//     those spans.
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
//     workflow.call.status. A Call's or Spawn's action is the child's flow,
//     without the options the record keeps beside it ("bill detach").
//   - workflow.call.duration (histogram, seconds): every finished call (done
//     or failed), from its first try's start to its end, by the host's
//     clock, with the attributes of workflow.call.records.
//   - workflow.run.status_changes (counter): every change of a run's status
//     the host shows, with workflow.flow and workflow.run.status: running
//     when a pass starts, the status its settle wrote (waiting, queued, done,
//     failed, changed, cancelled), continued when a generation ends in
//     ContinueAsNew (queued follows, for the next one), and each change made
//     without a pass of the run: an operator's cancel, resume or reset, a
//     child cancelled with its parent, a parent woken or stopped by its child,
//     a run a signal wakes or a claim ends. The engine also shows created when
//     it writes a run (a start, a child, a schedule's tick); RunInline does
//     not.
//   - workflow.runs.ended (counter): how often a run stopped: done, failed,
//     changed or cancelled, with workflow.flow and workflow.run.status, by its
//     own pass or by another write, each once.
//   - workflow.runs.unserved (gauge, {run}): the runs that wait although no
//     living worker has the code of their version, with workflow.flow and
//     workflow.flow.version. It is there only after WatchUnserved, which says
//     whom to ask; it is the one metric that reads the store, once for each
//     collection, and every process that watches gives the same number.
//
// The run counters count changes, not runs, so read workflow.runs.ended by
// workflow.run.status, never as one sum over every status: the sum can be more
// than the runs there are.
//
//   - A failed or changed run that is cancelled later counts twice, once for
//     each. That needs no person: a parent that ends done or cancelled cancels
//     its failed children too (unless they are detached), since a failed run
//     is still live: it can be resumed. So a child whose failure the parent
//     handled counts under both, failed and then cancelled.
//   - A run that is resumed or reset, or a child started again by its parent's
//     reset, counts again each time it stops.
//
// And they can miss some:
//
//   - A start in the app's transaction (Engine.StartTx, Engine.Tx) shows no
//     created, since it may still roll back; the run shows from running on.
//   - A change is shown after its write committed, so a process that dies in
//     between, or a store error that leaves it unknown whether the write
//     committed, loses it.
//
// For exact totals read the engine's runs, not these counters.
//
// Run ids, call keys, error codes and labels never become metric
// attributes, nor does a Wait's or a Select's action: that is a signal name
// the author chose, which can be built from data, so it would make a
// dimension without bound. A wait has no try span either, so its signal
// name is recorded nowhere. A host shows an Observer each record and each
// status change at most once, and no notice is counted twice.
//
// # Trace context from a start to its run
//
// A run's spans are not joined to the span that started it, nor to the
// caller's span under RunInline: a status notice carries no ctx, and the
// core has no place yet that carries a trace context from Start to the
// run's passes.
package otel
