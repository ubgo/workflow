package sentry

// Tag and context names set on events. They are fixed, so a Sentry search or
// alert rule written against them keeps working.
const (
	TagFlow        = "workflow.flow"    // the flow's name
	TagVersion     = "workflow.version" // the flow's version
	TagWhat        = "workflow.what"    // "run" or "try"
	TagStatus      = "workflow.status"  // a run's: failed or changed; a try's: retry or failed
	TagCall        = "workflow.call"    // the call's id ("charge"), when one is known; as varied as the ids the flow makes
	TagKind        = "workflow.kind"    // a try's call kind: do or run
	TagAction      = "workflow.action"  // a Do's action name
	TagCode        = "workflow.code"    // the error's codes, joined with "+"
	TagLabelPrefix = "workflow.label."  // a label the options let through: workflow.label.<key>
	ContextName    = "workflow"         // the per-run detail: run_id, instance, generation, attempt, try
)
