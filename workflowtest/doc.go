// Package workflowtest holds the tests a flow needs beside your own.
//
// A flow stops and starts again: its function runs from the top over the
// results that were saved. A flow that makes other calls the second time, for
// example because it goes over a map, passes a normal test and stops in
// production. [Check] runs a flow to its end with a clock that jumps, then runs
// the function again over the saved results, and fails the test when the two
// differ:
//
//	func TestCheckout(t *testing.T) {
//		out, err := workflowtest.Check(t, Checkout, Order{ID: "7"})
//		...
//	}
//
// [Answers] gives it the signals the flow waits for. A flow that does not wait
// can also be tested with workflow.RunInline alone, but then nothing runs it a
// second time.
//
// Both run one flow by itself. To test flows with their schedules, limits, queues
// and workers, run an engine on package memory with a clock the test moves: its
// section "Tests with a clock that jumps" shows how.
//
// [ReplayDir] is a check for before a deploy. It runs the new code over the saved
// histories of real runs, and fails when the new code would stop one of them.
// The files come from [SaveHistory] in a test, or from package engine/history
// for the runs of an engine. [Replay] is the same without files. Neither runs an
// action.
//
// [Requires] fails a test when a schedule needs something the production
// storage does not have, such as time zones.
//
// The suites that every store has to pass are in package journal/journaltest.
package workflowtest
