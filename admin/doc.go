// Package admin lets people look at the runs of one workflow engine and put
// them right: from Go code, over a JSON API, and on a web page.
//
// New wraps an *engine.Engine. An Admin lists runs, shows one with its calls,
// cancels, resumes, resets, moves and signals runs, and reads and changes
// pauses, schedules, workers and versions. A run that failed or stopped as
// changed carries an Advice: what an operator can do about it, in order.
//
// An operation that the backend has no ability for returns an
// *UnsupportedError, which matches workflow.ErrUnsupported; Features lists what
// this backend can do. A run or a schedule that does not exist is
// workflow.ErrNotFound, and a request that makes no sense is
// workflow.ErrMisuse.
//
// The page of a run says when an undo of it began (RunDetail.UndoBegan), and not what came
// of it: what undo.Run gave back is still shown as done, and stays in the text of the run's
// error. For a run that has stopped ask undo.Plan, in the program that has the actions.
//
// # The API and the page
//
// NewHandler serves both under any prefix. They are closed until you say who is
// who: while Auth.Identify or Auth.Authorize is nil, every path answers 403.
// Writes need Content-Type: application/json.
//
// Inputs, outputs and the values of signals are left out unless the Admin was
// made with WithPayloads, and labels unless it was made with WithLabels. The
// text of a run's error is always shown, since it is what an operator acts on:
// keep secrets out of the errors that your code returns. An error the API does
// not know is logged and answered as "internal error", so the text of a
// database never reaches a browser.
//
// # Runs a caller may not see
//
// Whoever is refused ActionShowRun on a run gets the same 404 for it as for a
// run that does not exist, on reads and on writes. One who may see a run but not
// act on it gets 403. Lists, bulk actions, links from other runs and the answers
// of a change all ask the same question, so a hidden run is left out of them,
// or its id is blank. The question is asked about the run's id, flow and
// labels, whether or not labels are shown.
//
// What a run saved is its own, and whoever may see it sees all of it: the
// outcome, error, input and output of its children too, as the run saved them,
// and its own error may name a child that is hidden. If a child is more secret
// than its parent, do not show the parent either.
//
// That there are more runs than the caller sees is not a secret: a page of a
// list may be short, or empty with a next. Nor are the queues, schedules,
// versions and workers: they are not asked about run by run.
//
// Admin's methods ask nobody: they are for code in the process.
package admin
