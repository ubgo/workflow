// Package workflowvet is a static check for code that defines flows with
// github.com/ubgo/workflow. Run it on its own:
//
//	go run github.com/ubgo/workflow/workflowvet/cmd/workflowvet@v0.3 ./...
//
// It finds what the compiler cannot see and a test may miss: a decision made on
// the clock, a random number, a map's order or an environment variable; a saved
// call from a goroutine the flow did not start; a branch that uses its parent's
// Ctx, or whose Future is thrown away; a Ctx kept past its pass; a side effect
// in a defer; a lock held across a saved call; an id that names a place in a
// list; a RetryPolicy that never retries; a Retry on a flow with no call to
// retry; a Timeout on a flow that gives work back. In a defer it sees a function that takes a context and, where it sees
// the saved calls of the function around it, a few of the standard library that
// take none: a net/http request, smtp.SendMail, a line of log or slog,
// fmt.Print, Exec of database/sql, a program run by os/exec. It is silent about
// what runs only after a panic or an error, and does not see any other side
// effect.
//
// It does not see the keys of a map collected into a slice and used unsorted.
//
// Those are advice: they are printed and fail nothing. Three things are
// errors, because each costs nothing today and everything later:
//
//   - a call input whose type another module declares: an upgrade that adds a
//     field stops every waiting run (accept one with //workflowvet:frozen);
//   - a Spawn whose group nobody waits on and that is not detached: its
//     children are cancelled when the flow ends (accept one with
//     //workflowvet:cancel-at-close);
//   - a payload type that changed against workflow.types.json, the snapshot of
//     the last release, in a way old or new code would misread, or that a
//     body with UpgradeFrom reads in another form than the older version
//     saved it: a call's result, a child's, a signal.
//
// Where such a body has a call id that is an expression and is written another
// way than in the older version, the two calls cannot be paired, and an advice
// says so.
//
// The snapshot sits in each package's directory. -types-update writes it, and
// refuses a breaking change unless -accept names its key, so every accepted
// break is in the reviewed diff.
package workflowvet
