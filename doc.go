// Package workflow is one typed contract for background work: plain jobs,
// delayed jobs, cron jobs and long workflows that stop for days and continue.
//
// A flow is a Go function with a name, bound to its types in one value:
//
//	var Checkout = workflow.Define("checkout", func(ctx workflow.Ctx, o Order) (Shipment, error) {
//		charge, err := workflow.Do(ctx, "charge", payments.Charge, payments.ChargeInput{Order: o.ID, Cents: o.Total})
//		if err != nil {
//			return Shipment{}, err
//		}
//		label, err := workflow.Do(ctx, "courier", courier.Book, courier.BookInput{Order: o.ID})
//		return Shipment{Charge: charge.ID, Label: label}, err
//	})
//
// A function with no saved call inside is a plain background job. A saved
// call (Do, Run, Go, Call, Spawn, Sleep, Wait, Select, Event) is kept when it
// finishes. When a run continues, after a crash, a sleep or a signal, the
// function runs again from the top and every finished call returns its saved
// result at once.
//
// The rule for authors: decide only on the input and on call results. The
// time, a random number, a database read and an HTTP request go inside a Do or
// a Run. When the code no longer fits a waiting run's history, the run stops
// as changed instead of guessing.
//
// The same flow runs with nothing saved (RunInline), on a folder of files
// (package filestore) and on an engine over a database; only the host
// changes. This package imports the standard library only.
package workflow

// Where to start in the code:
//
//	define.go    a flow and what it is defined with; ctx.go has what its body is given
//	calls.go     Do and Run; children.go, branch.go, wait.go and event.go have the other calls
//	attempt.go   one try of a call, from its hooks to its save; verdict.go decides what a failed one means
//	retry.go     when a failed try is made again
//	failure.go   the errors the core marks a failure with, and what an error means; errors.go keeps one as saved
//	inline.go    RunInline and its options; handle.go has a run on another host
//	schedule.go  a flow on a cron schedule
//	pass.go      one pass over a run; match.go lines the body's calls up with its history
//	history.go   the saved records in a pass; crew.go has its goroutines, ending.go how it ends
//	owed.go      what an earlier attempt gave back and this one must give back again
//	codec.go     how a value is saved; decode.go reads it back
//
// The tests that see what an app sees are in internal/contracttest, the rules
// of the repository in internal/gates.
