# Errors

This page lists every error value of the library that you can compare with `errors.Is`, by where you meet it. A name without a package is in the root package `workflow`.

<!-- snippet: examples/workers/again.go#once -->
```go
// startOnce starts the run of an order, or returns the one that somebody started already.
func startOnce(ctx context.Context, h workflow.Host, order Order) (workflow.Handle[string], error) {
	run, err := Fulfil.Start(ctx, h, order, workflow.Key("order-"+order.ID), workflow.KeepKey())
	switch {
	case errors.Is(err, workflow.ErrKeyConflict): // it matches ErrExists too: that run has another input
		return run, err
	case errors.Is(err, workflow.ErrExists):
		return run, nil
	}
	return run, err
}
```

Compare with `errors.Is`, never with `==` or by the text. The text says which run and which call, and it may get better in any release. A name on this page stays, see [Upgrading](upgrading.md).

## In your app

| Error | When | What to do |
|---|---|---|
| `ErrExists` | `Start` found a run with this key, or one that the same try of an action started | usually nothing: use the handle that came with it |
| `ErrKeyConflict` | the same key or run id, with another input; it matches `ErrExists` too | use a new key for new work, or look at the run the handle names |
| `ErrSkipped` | the flow's limit is full, and it says `SkipWhenFull`; or you triggered a schedule with `SkipIfRunning` whose last run goes on | usually nothing: the work was not started |
| `ErrNotFound` | there is no such run, or no such call in it | check the id and the store |
| `ErrRunEnded` | the run is there, but it is over | start a new run |
| `ErrUnknownSignal` | the flow does not list this signal; from `CheckSends`: no living worker accepts it | add it to `Accepts` in `Define`, and deploy the workers |
| `ErrUnsupported` | the backend lacks something this start or operation needs; the text names it | see [Backends](../layers/backends.md) |
| `ErrMisuse` | the library was used in a wrong way; the text says how | correct the code |

`Result` and `RunInline` return a `*workflow.RunError` for a run that did not end `done`. It has the run's id and state, and it matches the error the run ended with.

## In a flow

| Error | When | What to do |
|---|---|---|
| `ErrTimeout` | a try, a wait, a child or the whole run took too long | retry or raise the limit; do not assume that nothing was done |
| `ErrCancelled` | the run was cancelled | return it |
| `ErrChanged` | the code does not make the calls the run has saved | see [Determinism](../concepts/determinism.md) and [Changing a flow](../concepts/versions.md) |
| `ErrDecode` | saved bytes do not fit the Go type that reads them | keep the type readable, or raise the version |
| `ErrSecret` | a value marked as a secret would be saved | pass a reference, see [Secrets](../concepts/secrets.md) |
| `ErrUnsaved` | the work was done, and its result could not be saved: it does not encode, its text is not UTF-8, the codec refused it, or it was too big for the time of the write | it is no refusal: correct the result's type or make it smaller, then reset the run if the call is a `Do` that sends its key. Settle any other call by hand |
| `ErrNoDryRun` | a rehearsal came to work that cannot be rehearsed | give the action `DryRun` or `ReadOnly` |
| `ErrWaiting` | `RunInline` can do no more now | give it `Answers`, or go on later, see [Waiting](../concepts/waiting.md) |

A failed call returns a `*workflow.CallError`. Your own errors can be compared after a restart only if they have a code, see [Errors and retries](../concepts/errors-and-retries.md).

## Workers and operators

| Error | When | What to do |
|---|---|---|
| `ErrPinned` | the run belongs to another version of the flow, and this body does not serve it | keep the old body, or give the new one `UpgradeFrom` |
| `engine.ErrWouldStrand` | a worker with `StrictStrand` found live runs of an older version that no worker has a body for. It does not look for a newer one, as after a rollback | deploy with the old body beside the new one |
| `engine.ErrMovedOn` | the run went on after you looked at it, so your preview may be wrong | look again, then decide |
| `journal.ErrPlanChanged` | a reset or an undo came with the mark of a plan, and what that plan showed has changed since: a child charged meanwhile, say. Nothing was done | plan again, look at it, and use the new mark |
| `journal.ErrUnsettled` | a child may have done something, and only a person can say what became of it | see [Recovery](../concepts/recovery.md) |
| `journal.ErrStopping` | a child still runs an attempt that a reset has ended | wait; the run goes on by itself |
| `journal.ErrLeaseLost` | from a run: another worker has it now, and nothing was saved. From `versions.SetCurrent`, `Ramp` or `FollowFleet`: somebody changed the setting since you read it, and your change was not made | a run: nothing, that worker goes on with it. A version setting: read it again with `versions.Read`, and repeat your change if it is still right |
| `journal.ErrWithdrawn` | with `journal.ErrLeaseLost`: a run took the end of a child that somebody reset in that moment. Nothing was saved | nothing: the engine runs it again at once, and it waits for the child's new end. After `RunInline`, run it again |
| `journal.ErrNotWaiting` | an answer to one wait, sent with the id that the admin API shows beside it, came when the run had gone on or the time limit was over. It was not kept | look at the run again, and answer what it asks now |
| `journal.ErrTooSlow` | what a run saves, or a child's input, was too big for the time of the write, while the database answered others. The engine tries the run again, and fails it after [`MaxReclaims`](https://pkg.go.dev/github.com/ubgo/workflow/engine#MaxReclaims) such passes in a row | give the engine a longer [`Lease`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Lease), or save the value elsewhere and return a reference to it |
| `sqlstore.ErrSchemaTooNew` | a newer release has changed this database | deploy that release or a newer one |
| `sqlstore.ErrInvalid` | `Open` or a call was given something it cannot use | correct the setting the text names |

## Libraries

| Error | When | What to do |
|---|---|---|
| `undo.ErrNotCovered` | the run did something that undo cannot take back; nothing was undone | read the reasons, then give an undo action or skip them by name, see [Undo](../libraries/undo.md). |
| `undo.ErrNotOpened` | the codec could not open a payload now: its key service is down, or this host lacks the key; nothing was undone | call `undo.Run` again later, or where the key is held, and give nothing back by hand |
| `undo.ErrNotStopped` | the run, or one below or above it, is still at work, or went on while it was undone; it matches `ErrMisuse` too, so ask for this one first | wait until they have stopped, then call `undo.Run` again: it undoes nothing twice |
| `update.ErrNoReply` | the run stopped or moved on and did not answer | look at the run before you ask again: it may still act on the first request |
| `update.ErrReplyFailed` | the flow answered with an error | read its text |
| `ratelimit.ErrThrottled` | there is no room for the call now | the call is tried again later if its `Retry` allows one more try, else it fails. To wait without spending a try, use `TakeOrSnooze` |
| `guard.ErrSource` | the start does not say where it comes from, or may not come from there | see [Guard](../libraries/guard.md) |
| `cron.ErrBuilder` | a schedule built from Go calls is not valid | correct the call the text names |
| `cron.ErrCalendar` | a schedule given as a calendar is not valid | correct the field the text names |
| `cron.ErrZone` | the time zone is not known | check its name; a small container image may have no zones, then import `github.com/ubgo/workflow/cron/tzdata` |

## Other modules

| Error | When | What to do |
|---|---|---|
| `outbox.ErrAlreadyStarted` | one relay was started twice | start it once |
| `outbox.ErrInvalid` | a call was given something it cannot use | correct what the text names |
| `outbox.ErrSchemaTooNew` | a newer release has changed this database | deploy that release or a newer one |
| `pgnotify.ErrDriver` | the pool was not opened with the pgx driver for `database/sql` | open it with that driver |
| `pgxtx.ErrUnsupported` | something was asked of the transaction that this view does not have | use your own pgx transaction for it |
| `recorder.ErrDropped` | the recorder's buffer was full, or a shutdown ran out of time, and notices were lost | give it a larger buffer or a faster store; runs are not affected |
| `sentry.ErrLabelKey` | a label name cannot be a tag in Sentry | leave the label out, or rename it |
| `sentry.ErrNoHub` | no hub was given | make one with `sentry.NewHub` of sentry-go |

## Next

- [Errors and retries](../concepts/errors-and-retries.md): what an action can answer, and what is tried again.
- [What a run can be](run-states.md): the seven states.
- [Operations](../guides/operations.md): a run that stopped, and what to do with it.
