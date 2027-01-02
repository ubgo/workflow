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
//	}, workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second}))
//
// The last line lets every call of the flow try five times. Without a [Retry] a
// call is tried once.
//
// A function with no saved call inside is a plain background job. A saved
// call (Do, Run, Go, Call, Spawn, Sleep, Wait, Select, Event) is kept when it
// finishes. When a run continues, after a crash, a sleep or a signal, the
// function runs again from the top and every finished call returns its saved
// result at once.
//
// The rule for authors: decide only on the input and on call results. The
// time, a random number, a database read and an HTTP request go inside a Do or
// a Run. What charges, sends or books goes inside a Do, and its action sends
// CallKey to the provider, since a call can run twice. When the code no longer
// fits a waiting run's history, the run stops as changed instead of guessing.
//
// The same flow runs with nothing saved (RunInline), on a folder of files
// (package filestore) and on an engine over a database; only the host
// changes. This package imports the standard library only.
//
// For a first worker see the example of package
// [github.com/ubgo/workflow/engine]: with Go 1.27 or later
// "go doc github.com/ubgo/workflow/engine.Example" prints it, and "go doc -ex" lists the
// others (go doc prints many of them twice), but not those of methods: open one by its name,
// such as engine.ExampleEngine_Reset_failedChild. Else read it on pkg.go.dev or in
// example_test.go.
// For what a failed call returns to the body, and how to tell one error from another, see
// [CallError].
//
// # Which one do I need
//
//   - Start once per order: [Key] with [KeepKey]. With Key alone the order can start again
//     when its run is done; while the run stands failed it cannot, with either of them.
//   - Start later or on a timetable: [At], [Schedule]. A failed run stops no later tick.
//   - Start in the transaction that saves the order: Engine.Tx of package engine.
//   - Call another service: [Do] with an [Action]. A small step of your own: [Run].
//   - Try again, or never again: [Retry], [Permanent]. Never by a loop around a [Do].
//   - Wait for a person or a webhook: [Wait]; for the first of several: [Select].
//   - Send the answer that a person typed as JSON, when the program does not know its type:
//     Engine.Deliver of package engine, which says what it refuses.
//   - Ask a running flow and get its reply: package update. While slow work goes on:
//     [Spawn] the work, and [Select] over the requests and [Group.Done].
//   - Side by side in one run: [Go]. As runs of their own: [Call], [Spawn]. When one of
//     them fails, it is repaired through the parent, and that stops those that still work.
//   - Long work that a person must be able to repair alone: [Flow.Start] in a [Do], and
//     not Spawn. It reports back with [Send], and takes ErrRunEnded for an answer, since the
//     first run may be over by then. See [Detach].
//   - At most n runs at work at once, or n a day: [Flow.LimitBy]. At most n calls a minute:
//     package lib/ratelimit, in the module github.com/ubgo/workflow/lib (go get it first, and
//     go doc shows it too).
//   - Hold the payments of one customer and let all others go on: LimitBy with a key for each
//     customer and [ReleaseWhileWaiting], and Engine.SetLimit with that key and
//     backend.MaxRuns(0). Time limits go on meanwhile: see there.
//   - At most n places that stay taken when the run fails (a shelf, a seat, a room): rows in
//     a table of your own. LimitBy counts runs that work or wait, and gives the place of a
//     failed or changed run to the next. See Example_placesInATable of package engine.
//   - Waiting work in an order of your own, such as one that moves up what has waited for
//     long: rows in a table too, as in that example, where your query picks the next one. The
//     [Priority] of a run never changes.
//   - Give back what was done: calls of the body made with [Compensating], one after another,
//     or each in a branch of [Go] when a provider that is down may not hold up the others. The
//     table in docs/concepts/giving-back.md says which settings go together there. A
//     run that has stopped gives nothing back by itself: package undo does it from outside.
//   - Go on for years: [Flow.ContinueAsNew]. Change the code of waiting runs: [Version].
//   - Repair a failed run: Engine.PlanReset, then Engine.Reset. When only the flow's own
//     code was wrong: Engine.Resume.
//   - Test it: package workflowtest.
//
// # What a type can say of itself
//
// An action or a value says these with a method or a tag, and none of them needs an
// import of this package:
//
//   - [Keyed]: the action may run again with no second effect, since it sends its CallKey.
//   - [ReadOnlyAction]: it only reads. [NoEffectAction]: it leaves nothing behind.
//   - [DryRunner]: it can rehearse itself.
//   - A method Permanent() bool on an error: no retry changes it, see [IsPermanent].
//   - [Secret]: a value of the type is never saved.
//   - The tag `workflow:"required"` on a field: saved bytes that lack it stop the
//     run as changed, where a zero would do harm, such as an amount. Package undo, Ask
//     of package update and an outbox relay refuse them too. [Handle.Result] does not.
//
// # Words
//
//   - A pass is one execution of a flow's function from its top, in which the
//     finished calls return what was saved.
//   - A run is parked when its pass has ended at a call that must wait, for a
//     time, a signal or a child: it holds no worker, and a later pass goes on.
//   - A record is one saved call of a run, or one signal kept for it: see
//     [journal.Record].
//   - A pin is the [Version] of the flow whose function runs the run: the one it
//     was started with, until an operator moves the run or a new generation takes
//     a later one ([ContinueFrom]).
//   - A generation is the part of a run between two uses of ContinueAsNew,
//     counted from 1, with an input and records of its own.
//   - An attempt is the part of a run between two resets, counted from 1 over all
//     its generations. In a [RetryPolicy], Attempts means the tries of one call.
//   - A host is what keeps runs and makes their passes: [RunInline] with its
//     store, or an engine, which other code reaches as a [Host].
package workflow

// Where to start in the code:
//
//	define.go    a flow, what it is defined with and its schedules; ctx.go has what its body is given
//	calls.go     Do and Run; children.go, branch.go and wait.go have the other calls
//	attempt.go   one try of a call, from its hooks to its save, and what a failed one means
//	retry.go     when a failed try is made again
//	failure.go   the errors the core marks a failure with, and what an error means; errors.go keeps one as saved
//	inline.go    RunInline and its options; inline_pass.go makes its passes, handle.go has a run on another host
//	pass.go      one pass over a run; match.go lines the body's calls up with its history and with what is still to give back
//	history.go   the saved records in a pass; branch.go has its goroutines, ending.go how it ends
//	codec.go     how a value is saved; decode.go reads it back
//
// The tests that see what an app sees are in internal/contracttest, the rules
// of the repository in internal/gates.
