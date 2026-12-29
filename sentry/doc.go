// Package sentry sends workflow failures to Sentry, through
// github.com/getsentry/sentry-go, as a workflow.Observer.
//
//	rep, err := sentry.New(hub)
//	eng := engine.New(backend, engine.Observe(rep.Observer()))
//	go rep.Start(ctx)   // sends while the app runs
//	// on shutdown: end ctx, wait for Start to return, then
//	rep.Flush(shutdownCtx)
//
// RunInline takes the same observer: workflow.Observe(rep.Observer()).
//
// # What is sent
//
// By default, one event per run that stops failed. WithChanged adds one per
// run that stops changed (the code no longer fits its history), and WithTries
// one per failed try of a Do or a Run, a retried try and a call's last one
// alike. Nothing else is sent: not a cancelled run, not a snoozed call (one
// that snoozes past its limit has failed, and WithTries reports that), not a
// failed Call (the child's own run is reported).
//
// It is best effort, as any app's Observer: one event per failure notice the
// host gives it, built from the notice's fields, and nothing is remembered
// across notices. A run that fails, is resumed (here or in another process)
// and fails again is reported twice, and a notice the host tells twice is
// sent twice; Sentry groups such events into one issue by fingerprint. A
// pass end that wrote no end (Observed.Left other than PassSettled) is no
// failure. A run event's time is when it is sent: Observed carries no time.
//
// Each event carries the error, with no stack trace (the sending
// goroutine's stack says nothing of the failure), level LevelError for a run and LevelWarning
// for a try (WithLevels), the tags in names.go and a "workflow" context with
// the run id, its instance, generation and attempt, and the try. A tag value
// has its control characters turned into spaces and is cut to 200 bytes,
// since Sentry drops a tag with either. The input, the output and every
// payload are never read: an Observed record carries none of them. Error
// text is another matter, since an error may quote what it was given:
//
//   - A try's event sends no error text: only its call's id and its codes.
//     WithErrorText sends the action's error as the journal saved it. A
//     sealing codec takes the library's own decode text out of that, never
//     what the action wrote, so an action that writes its input into its
//     error then sends that input on its try events.
//   - A run's event sends no error text: only the failed call's key ("pay#0"),
//     the error's kind (TypeCall or TypeError) and its codes, since the text
//     may be the flow's own, a child flow's, an action's or a panic's.
//     WithErrorText sends it, as the host hands it over: the engine and
//     RunInline both hand over the error rebuilt from what was saved, never
//     the live one.
//
// The key and the codes are the host's (Observed.Call, Observed.Code), which
// the core takes from the call error it built itself, never from an error's
// text: a flow's own error that reads "invoice#4411: overdue" names no call,
// and no app can build a CallError with a key or a code. A key that is not in
// the core's form ("<id>#<n>") is neither tagged nor sent all the same, since
// Observed.Call is a plain field any caller of the observer can fill. The
// error's kind follows the checked key: TypeCall when the key is in that
// form, TypeError otherwise. The default fingerprint uses no call key.
//
// The run's id is always sent, in the "workflow" context as run_id. An id
// the library made says nothing, but under RunInline with RunIDOf the id is
// the author's run key, which may hold a user id or an email. This package
// does not hash or drop it by default; WithEvent can (delete
// ev.Contexts[ContextName]["run_id"], or replace it with a hash).
//
// The run's labels are not sent by default, since they can hold tenant or user
// ids; WithLabels or WithAllLabels opts in, reading them from a LabelSource
// (the engine) when the event is sent, each read bounded by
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
// a fixed queue of 256 and returns; when the queue is full the failure is
// dropped and counted (Dropped). Start runs the goroutine that builds and
// sends the events until its ctx ends. Flush sends what is queued when it is
// called, until its ctx ends, then flushes the client: shutdown is ending
// Start's ctx, waiting for Start to return, then Flush with the caller's
// ctx. A label read is bounded only by WithLabelTimeout, and a send left
// running keeps its read. There is no
// shutdown timeout of this package's own. Each send runs on a goroutine of
// its own, so a transport or BeforeSend that blocks is left running when
// Start's or Flush's ctx ends, and never holds them past it. Flush waits for
// sends in flight, one Start left running included, until its ctx ends. A hub with no client counts its
// failures in Dropped.
//
// # Hub
//
// New takes the hub to send through, never a global one: build it from a
// client with sentry.NewHub(client, sentry.NewScope()). Each event is sent
// on a clone of the hub, so the app's scope (release, user) is added and
// never changed.
package sentry
