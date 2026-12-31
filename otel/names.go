package otel

// ScopeName is the instrumentation scope of the tracer and the meter.
const ScopeName = "github.com/ubgo/workflow/otel"

// The attribute keys of spans and metrics.
const (
	AttrRun           = "workflow.run"            // spans only: the run's id
	AttrFlow          = "workflow.flow"           // the flow's name: on run spans and the Observer's metrics
	AttrFlowVersion   = "workflow.flow.version"   // run spans and MetricRunsUnserved only: the body's version
	AttrRunGeneration = "workflow.run.generation" // run spans only: the generation, from 1
	AttrRunAttempt    = "workflow.run.attempt"    // run spans only: the attempt, from 1
	AttrCallKey       = "workflow.call.key"       // spans only: the call's position, "charge#0"
	AttrCallKind      = "workflow.call.kind"      // do, run; on records also call, spawn, sleep, wait, select
	AttrCallAction    = "workflow.call.action"    // a Do's action; on records also a child's flow (a wait's signal never)
	AttrCallTry       = "workflow.call.try"       // spans only: the try, from 0
	AttrCallOutcome   = "workflow.call.outcome"   // how a try ended: one of the Outcome values
	AttrCallStatus    = "workflow.call.status"    // a saved record's status: done, failed, retry, snooze
	AttrRunStatus     = "workflow.run.status"     // a run's status
	AttrRunLost       = "workflow.run.lost"       // run spans only: true on a pass whose end notice never came
	AttrRunLeft       = "workflow.run.left"       // run spans only: how the pass ended (Observed.Left): settled, gave back, stopped, lease lost, settle failed
	AttrErrorCall     = "workflow.error.call"     // run spans only: the failed call that ended the pass, "charge#0"
	AttrErrorCode     = "workflow.error.code"     // spans only: the saved error's codes, joined with "+"
	AttrTenant        = "workflow.tenant"         // call spans only, with WithTenant
	AttrLabelPrefix   = "workflow.label."         // call spans only, with WithLabels or WithAllLabels: workflow.label.<key>
)

// EventRunStatus is the event a pass's span gets for a status the pass shows
// without ending (continued, for ContinueAsNew), with AttrRunStatus.
const EventRunStatus = "workflow.run.status"

// The metric names.
const (
	// MetricTryDuration is a histogram, in seconds, of every try the Hooks
	// watch, with AttrCallKind, AttrCallAction and AttrCallOutcome.
	MetricTryDuration = "workflow.call.try.duration"
	// MetricCallRecords counts saved call records that end a try or a call,
	// with AttrFlow, AttrCallKind, AttrCallAction and AttrCallStatus.
	MetricCallRecords = "workflow.call.records"
	// MetricCallDuration is a histogram, in seconds, of finished calls: from
	// the first try's start to the end, retries and waits included, with the
	// attributes of MetricCallRecords.
	MetricCallDuration = "workflow.call.duration"
	// MetricRunStatus counts every change of a run's status, with AttrFlow and
	// AttrRunStatus, whoever made it (see the package doc for the few changes
	// no host shows).
	MetricRunStatus = "workflow.run.status_changes"
	// MetricRunEnds counts how often a run stopped (done, failed, changed or
	// cancelled), with AttrFlow and AttrRunStatus. One run can stop more than
	// once: failed and then cancelled, or again after a resume or a reset, so
	// read it by status, not summed over every status.
	MetricRunEnds = "workflow.runs.ended"
	// MetricRunsUnserved is a gauge of the runs that wait although no living
	// worker has their code, with AttrFlow and AttrFlowVersion. It is measured
	// once WatchUnserved was called.
	MetricRunsUnserved = "workflow.runs.unserved"
)

// Outcome is how one try ended, as AttrCallOutcome says it. It is read from
// the try's error in its saved form, by its codes, never by its text.
type Outcome string

const (
	OutcomeOK        Outcome = "ok"        // the try returned no error
	OutcomeError     Outcome = "error"     // a failed try; the call's retry policy decides what follows
	OutcomePermanent Outcome = "permanent" // a failure marked workflow.Permanent
	OutcomeSnooze    Outcome = "snooze"    // workflow.Snooze: tried again later, not an error
	// OutcomeInterrupted is a try that failed after its pass was stopped (the
	// host stops, the run was cancelled or timed out, the lease was lost).
	// The core saves none of it, so it is no failed try of the call, with one
	// exception a hook cannot tell: a try whose result does not encode is
	// saved as failed even then.
	OutcomeInterrupted Outcome = "interrupted"
)
