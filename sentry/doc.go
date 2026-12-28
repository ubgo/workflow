// Package sentry sends workflow failures to Sentry, through
// github.com/getsentry/sentry-go, as a workflow.Observer.
//
//	rep, err := sentry.New(hub)
//	eng := engine.New(backend, engine.Observe(rep.Observer()))
//	go rep.Start(ctx)
//	defer rep.Flush(shutdownCtx)
//
// RunInline takes the same observer: workflow.Observe(rep.Observer()).
//
// # What is sent
//
// By default, one event per run that stops failed. WithChanged adds one per
// run that stops changed (the code no longer fits its history), and WithTries
// one per failed try of a Do or a Run, a retried try and a call's last one
// alike. Nothing else is sent: not a cancelled run, not a snoozed call, not a
// failed Call (the child's own run is reported).
//
// Each event carries the error, level LevelError for a run and LevelWarning
// for a try (WithLevels), the tags in names.go and a "workflow" context with
// the run id, its instance and the try. The input, the output and every
// payload are never read: an Observed record carries none of them. Error
// text is another matter, since an error may quote what it was given:
//
//   - A try's event sends the action's error as the journal saved it. A
//     sealing codec takes the library's own decode text out of that, never
//     what the action wrote, so an action that writes its input into its
//     error sends that input on its try events.
//   - A run's event sends no error text: only the failed call's key ("pay#0"),
//     the error's kind (TypeCall or TypeError) and its codes, since the text
//     may be the flow's own, a child flow's, an action's or a panic's.
//     WithErrorText sends it: today the engine and RunInline hand an Observer
//     the live error, so that text includes a decoder's text that a sealing
//     codec takes out of what it saves.
//
// The engine may hand an Observer the run's error live (a *workflow.CallError
// for a failed call) or rebuilt from the journal. Nothing is read from an
// error's text, which the flow may write to look like anything, so the event
// is built from what both forms carry: the codes, read through the table
// given to WithErrors (only the built-in ones without it), and the failed
// call's key where the error carries it as a fact, in the core's key form
// ("<id>#<n>"). An error whose chain is longer than 64 errors, or wraps
// itself, gives no key, no code and no text. The rebuilt form carries
// no key today, so its event names no call and its kind is TypeError; a
// rebuilt error with a CallKey() string method gets its key. The fingerprint
// uses neither, so both forms of one failure group alike. The rebuilt form
// also loses the code abandoned until the core's saved codes include it.
//
// The run's labels are not sent either, since they can hold tenant or user
// ids; WithLabels or WithAllLabels opts in, reading them from a LabelSource
// (the engine) when the event is sent, one read at a time under
// WithLabelTimeout. The default fingerprint groups events by flow, a try's
// kind and action, and error code (an error with no code by a hash of what
// the event sends of it; see DefaultFingerprint), so a failure that keeps
// coming back is one Sentry issue; the call's id is left out of it, since an
// id built from data would split the issue (WithFingerprint replaces it).
// WithEvent sees each event last and may change or drop it.
//
// # It never blocks
//
// The observer runs inside a pass and must not block, while sentry-go can:
// a transport may send on the caller's goroutine, and the client runs event
// processors and BeforeSend there. So the observer only puts the failure on
// a bounded queue (WithQueue, 256 by default) and returns; when the queue is
// full the failure is dropped and counted (Dropped). Start runs the
// goroutine that builds and sends the events; when its ctx ends it sends the
// failures queued until then and returns, and one queued later waits for a
// Flush or the next Start. Flush waits until every failure queued before it
// is handed to sentry-go, sending them itself when no Start runs (and none
// queued after it), and then flushes the client: call it with a deadline
// before the process exits. A hub with no client counts its failures in
// Dropped.
//
// # Hub
//
// New takes the hub to send through, never a global one: build it from a
// client with sentry.NewHub(client, sentry.NewScope()). Each event is sent
// on a clone of the hub, so the app's scope (release, user) is added and
// never changed.
package sentry
