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
// A run end the engine settled at the end of a pass, which it may tell
// twice, is sent once, and again after the run is queued or running anew.
// Any other end, one with no pass (a failed admission), is sent every time,
// since another process may have resumed the run unseen. So a rare
// duplicate event is possible, from overlapping passes or an end with no
// pass; keying on a pass identity is planned once the engine gives one on
// Observed. A run event's time is when it is sent: Observed carries no time.
//
// Each event carries the error, level LevelError for a run and LevelWarning
// for a try (WithLevels), the tags in names.go and a "workflow" context with
// the run id, its instance, generation and attempt, and the try. A tag value
// has its control characters turned into spaces and is cut to 200 bytes,
// since Sentry drops a tag with either. The input, the output and every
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
//     WithErrorText sends it, as the host hands it over: RunInline hands
//     over the error rebuilt from what was saved.
//
// The key and the codes are the host's (Observed.Call, Observed.Code), which
// the core reads from the saved error, never from its text, so the live
// error and its rebuilt form give the same event. A key that is not in the
// core's form ("<id>#<n>") is neither tagged nor sent, since a flow can build
// a CallError whose Call is the input. The error's kind follows the checked
// key: TypeCall when the key is in that form, TypeError otherwise. The default fingerprint uses no call key.
//
// The run's id is always sent, in the "workflow" context as run_id. An id
// the library made says nothing, but under RunInline with RunIDOf the id is
// the author's run key, which may hold a user id or an email. This package
// does not hash or drop it by default; WithEvent can (delete
// ev.Contexts[ContextName]["run_id"], or replace it with a hash).
//
// The run's labels are not sent by default, since they can hold tenant or user
// ids; WithLabels or WithAllLabels opts in, reading them from a LabelSource
// (the engine) when the event is sent, one read at a time under
// WithLabelTimeout. The default fingerprint groups events by flow, a try's
// kind and action, a run error's kind, and error code (an error with no code by a hash of what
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
// failures queued until then for at most WithShutdownDrain (5 seconds by
// default, label reads included), drops and counts what is left, and
// returns; one queued later waits for a Flush or the next Start. Flush waits
// until every failure queued before it is handed to sentry-go, sending them
// itself when no Start runs (and none queued after it), and then flushes the
// client. On shutdown, end Start's ctx, wait for Start to return, then call
// Flush with a deadline so the client sends what it holds. A hub with no
// client counts its failures in Dropped.
//
// # Hub
//
// New takes the hub to send through, never a global one: build it from a
// client with sentry.NewHub(client, sentry.NewScope()). Each event is sent
// on a clone of the hub, so the app's scope (release, user) is added and
// never changed.
package sentry
