// Package undo takes back what a run did: it gives back the money, frees the
// seat, cancels the label.
//
// It is for a run that has stopped (done, failed, changed or cancelled) and that should
// not have happened, such as an order for the wrong day or a wrong import. A flow
// that notices a problem while it still runs gives things back itself, with
// workflow.Compensating.
//
// # How to use it
//
// Give an action two more methods, CanUndo and Undo (see [Undoer]). Then pass
// those actions to [Run], with the store and the id of the run:
//
//	charge, _ := undo.Undoable(Charge{})
//	res, err := undo.Run(ctx, store, "order-42", []undo.Action{charge})
//
// Run calls the Undo of every Do that finished, newest first. That includes the
// calls of child runs, and those made before the run was reset. [Plan] says what
// Run would do and changes nothing.
//
// Each effect is undone by a small run of its own. So after a crash or a failed
// undo, call Run again with the same arguments: what was undone is not undone a
// second time.
//
// # What it cannot undo
//
// Only a Do has an action, so only a Do can be undone. Run passes over each
// workflow.Run and names it in Result.Passed. Read that list.
//
// Run passes over what the flow gave back itself with workflow.Compensating. A
// give-back without that link, such as one for the work of a Spawn's children, is work
// like any other to it. Name both with [Skip], the give-back and what it gave back: with
// the first alone, Run gives the same back a second time.
//
// # What goes wrong
//
//   - [ErrNotCovered]: a call has no undo action in the list, or nobody knows
//     whether it happened, or its history is no longer kept. Nothing was undone.
//     The error is a [NotCoveredError], and its Keys are the names of those calls.
//     Pass the action, or deal with the call by hand and name it with [Skip].
//     "~body" is work that a flow did outside any saved call.
//   - workflow.ErrMisuse: the run has not stopped, it was a dry run, two actions
//     have one name, a name in [Skip] is none that the run has, or a run moved while
//     it was undone. It is also the answer for
//     a run that a compensation made, or that is under one: what gives back is
//     never undone. And for a child run of which a run above it may have given
//     something back: undo the topmost run.
//   - Any other error is from the store, or the error of an Undo that failed.
//     Result.Undone lists what was undone before it.
//
// Undo does not change the run itself: it is still done or failed, and a later
// reset takes its saved calls as made. Cancel a failed run before you undo it, so
// that nobody resumes it.
package undo
