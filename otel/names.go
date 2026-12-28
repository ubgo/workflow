package otel

// ScopeName is the instrumentation scope of the tracer and the meter.
const ScopeName = "github.com/ubgo/workflow/otel"

// The attribute keys of spans and metrics.
const (
	AttrRun         = "workflow.run"          // spans only: the run's id
	AttrFlow        = "workflow.flow"         // metrics of the Observer: the flow's name
	AttrCallKey     = "workflow.call.key"     // spans only: the call's position, "charge#0"
	AttrCallKind    = "workflow.call.kind"    // do, run, body; on records also call, spawn, sleep, wait, select
	AttrCallAction  = "workflow.call.action"  // a Do's action; on records also a wait's signal or a child's flow
	AttrCallTry     = "workflow.call.try"     // spans only: the try, from 0
	AttrCallOutcome = "workflow.call.outcome" // how a try ended: one of the Outcome values
	AttrCallStatus  = "workflow.call.status"  // a saved record's status: done, failed, retry, snooze
	AttrRunStatus   = "workflow.run.status"   // a run's status
	AttrTenant      = "workflow.tenant"       // spans only, with WithTenant
	AttrLabelPrefix = "workflow.label."       // spans only, with WithLabels or WithAllLabels: workflow.label.<key>
)

// The metric names.
const (
	// MetricTryDuration is a histogram, in seconds, of every try the
	// Interceptor wraps, with AttrCallKind, AttrCallAction and AttrCallOutcome.
	MetricTryDuration = "workflow.call.try.duration"
	// MetricCallRecords counts saved call records that end a try or a call,
	// with AttrFlow, AttrCallKind, AttrCallAction and AttrCallStatus.
	MetricCallRecords = "workflow.call.records"
	// MetricCallDuration is a histogram, in seconds, of finished calls: from
	// the first try's start to the end, retries and waits included, with the
	// attributes of MetricCallRecords.
	MetricCallDuration = "workflow.call.duration"
	// MetricRunStatus counts every change of a run's status, with AttrFlow and
	// AttrRunStatus.
	MetricRunStatus = "workflow.run.status_changes"
	// MetricRunEnds counts runs that stopped (done, failed, changed or
	// cancelled), with AttrFlow and AttrRunStatus.
	MetricRunEnds = "workflow.runs.ended"
)

// Outcome is how one try ended, as AttrCallOutcome says it.
type Outcome string

const (
	OutcomeOK        Outcome = "ok"
	OutcomeError     Outcome = "error"     // a failed try; the call's retry policy decides what follows
	OutcomePermanent Outcome = "permanent" // a failure marked workflow.Permanent
	OutcomeSnooze    Outcome = "snooze"    // workflow.Snooze: tried again later, not an error
	OutcomeUnwound   Outcome = "unwound"   // a body's pass parked, continued as new or stopped: not an error
	OutcomePanic     Outcome = "panic"     // a job's body panicked
)
