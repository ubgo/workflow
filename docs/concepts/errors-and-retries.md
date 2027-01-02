# Errors and retries

Bob pays 25.00. The payment provider is busy, twice, and answers on the third try. Bob sees one payment and never hears of the trouble. This page shows how to get that, and what to do when the provider says no.

## A call retries, not the flow

Give the call a [RetryPolicy](https://pkg.go.dev/github.com/ubgo/workflow#RetryPolicy):

<!-- snippet: examples/errors-and-retries/main.go#retry -->
```go
policy := workflow.RetryPolicy{Attempts: 5, Initial: time.Second, Max: time.Minute}
return workflow.Define("pay", func(ctx workflow.Ctx, p Payment) (string, error) {
	return workflow.Do(ctx, "charge", charge, p, workflow.Retry(policy))
})
```

```text
  +0s: provider busy
  +1s: provider busy
  +3s: charged
  result: ch_1 <nil>
```

The first number is the time since the start. The example uses a clock that jumps, so nothing really waits.

A failed try is repeated inside the call, with the same input and the same [CallKey](https://pkg.go.dev/github.com/ubgo/workflow#CallKey). The function never sees a failed try: `Do` returns once, with the result or with the final failure.

**Without a policy a call fails at its first failed try.** [Retry](https://pkg.go.dev/github.com/ubgo/workflow#Retry) on `Define` sets a default for all calls of the flow; `Retry` on a call replaces it.

| Field | Meaning |
|---|---|
| `Attempts` | tries in all, the first one included. 0 with no `Until`: one try, no retry |
| `Initial` | the first delay; it doubles each time. 0: try again at once |
| `Max` | the longest delay. 0: no limit |
| `Jitter` | 0.2 moves each delay by up to 20% either way, so that many runs do not return together. It is a share from 0 to 1, and 20 is refused |
| `Until` | no try starts this long after the first one, also when the run was stopped meanwhile: see [Late tries](#late-tries) |
| `DelayFor` | a function that chooses the delay for an error: `true` uses its delay, `false` the normal one |

A policy with a delay and neither `Attempts` nor `Until` would never retry, so it is refused with `ErrMisuse`, as is a number below 0. Only the `Until` of one call may be below 0, when you compute it: the time is over then, so the call has one try and no second one. With `Until` alone, there is no limit on the number of tries before the deadline: give it an `Initial`, or they follow each other with no pause. With `Attempts` and `Until`, whichever ends first counts. `DelayFor` chooses a delay only; it cannot stop the retries.

### Late tries

A program can stop on Friday between two tries and be started again on Monday. With `Until`, the next try does not start then: the call fails, and a person decides. If the last try ended, you get its error. If it was cut off, the error has the code `abandoned` and says that nobody knows whether the try acted. The failure is no definite no, unless no try ever sent anything. So a [reset](recovery.md) sends the same key again, and the time counts from the beginning.

This matters where a late try does harm, as with a [payment](../guides/payment-provider.md#after-the-provider-forgot). It has a price: a run that was down, or stood in a queue between two tries, for longer than `Until` needs a person, also when a late try would have been fine. For such work leave `Until` out and use `Attempts`. And keep `Until` well above the delays: a retry that is due a moment before the bound may start a moment too late.

## What an action can answer

The error an action returns says what to do next:

<!-- snippet: examples/errors-and-retries/main.go#answers -->
```go
later := workflow.RetryAfter(30*time.Second, errors.New("429 too many requests"))
closed := workflow.Snooze(2 * time.Hour)
declined := workflow.Permanent(fmt.Errorf("bank: %w", ErrDeclined))
limited := workflow.Permanent(&LimitError{Left: 900})
```

- **Any other error** is a failed try. The policy decides.
- **[RetryAfter](https://pkg.go.dev/github.com/ubgo/workflow#RetryAfter)** is a failed try that also names the delay, for a `Retry-After` header. It counts as a try, so it needs a policy that allows one more. `Max` does not cut that delay, nor one from `DelayFor`.
- **[Snooze](https://pkg.go.dev/github.com/ubgo/workflow#Snooze)** is not a failure: "not now, ask me again in two hours". It does not count as a try and needs no policy. A call may snooze 100 times, and never past its policy's `Until`. After that the call fails.
- **[Permanent](https://pkg.go.dev/github.com/ubgo/workflow#Permanent)** is a definite no. No other try follows.

`later` and then `closed`:

```text
  +0s: 429 too many requests
  +30s: workflow: snooze for 2h0m0s
  +2h0m30s: charged
  result: ch_1 <nil>
```

### What a definite no means

`Permanent` says two things: a retry will not help, and *you know that nothing was done*. A declined card is one. A timeout is not: the provider may have done the work, so leave it unmarked.

It speaks for the earlier tries of the call too, because they used the same key. Say the first try sent a charge and lost the reply, and the second finds that the customer is closed. That is no answer to the charge. The library helps when the check comes first: a try that says no before it read `CallKey` speaks for itself alone. The call then may have happened, `IsPermanent` is false, and the next reset sends the old key. That holds also for a `Keyed` action that never reads the key, since it may have done its work without it. After a reset the call itself also remembers: a no for a call that an earlier attempt did, or may have done, is not `IsPermanent`, and its text says so. Only when nobody knew, and the no came under the same key, is it taken as the answer for that attempt too. A provider that has forgotten the key by then answers for the new request alone: look there first. When the try has read the key, ask the provider before you say `Permanent`.

It speaks for the whole action, and in a plain job for the whole body. After the body did one thing, do not return the no of the next one: that would say that the first was not done either, and the customer may pay for it twice. Make each a `Do`, so each has a key and an answer of its own.

The library never says `Permanent` for you. When an action starts another run, waits for it and returns its error as it is, `IsPermanent` is false in the flow, also when that run was refused and did nothing: the action may have charged before. When you know that the action did nothing itself, put `Permanent` around the error, but only when `IsPermanent` is true for it: a run that timed out may have done its work.

When an action did its work and its result cannot be saved, for example a number that is `NaN` or text that is not valid UTF-8, the call fails with [`ErrUnsaved`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables) and `IsPermanent` is false: the money was taken. No other try follows.

### The key service is away when the work is done

There is one case in which finished work is done again. When you [encrypt the payloads](secrets.md#encrypt-the-payloads) and the codec cannot seal a result, the library has no answer to save. That may pass, so **with a `Retry` the action runs again**, like after any failed try. Without one the call fails with `ErrUnsaved`.

The program lets the key service fail once, just after the payment, and counts what the provider took:

```text
a Retry, and the key is sent:
  the action runs
  the action runs
  payments: 1 unsaved: false
a Retry, and no key is sent:
  the action runs
  the action runs
  payments: 2 unsaved: false
no Retry:
  the action runs
  payments: 1 unsaved: true
```

So send the `CallKey` to the provider, as [a payment should](../guides/payment-provider.md), and a `Retry` is safe. When a provider takes no key and the work must not be done twice, leave the call without a `Retry`, and let a person look at the provider when it fails. A `Retry` on `Define` counts for that call too: give the call `Retry(RetryPolicy{})`, which is one try.

A no speaks for its own call, not for the whole run. When a run was refused after it did other work that stands, `IsPermanent` is false for the error that `Call`, `Result` or `RunInline` gives, and the text says what may still stand. Who reads that asks `undo.Plan` first, and pays or gives back after that: [the steps](../libraries/undo.md#an-error-says-may-still-stand). An error of `Result` or `RunInline` that is no `*RunError`, such as one of the store or of the codec, says nothing of the run, and `IsPermanent` is false for it too. [Children](children.md#a-child-that-did-part-of-its-work) shows what a parent does then.

The same holds when you join two errors with `errors.Join`. `IsPermanent` is true only when no failed call or run among them did work that stands, or may have. A plain error of your own beside the no changes nothing.

An action that asks two providers has to say which answer is missing. Give the error of a lost reply a method that says so, and mark only the no:

<!-- snippet: examples/errors-and-retries/main.go#two -->
```go
// noReply is the error of a provider whose answer never came.
type noReply struct{ err error }

func (e noReply) Error() string   { return "no reply: " + e.err.Error() }
func (e noReply) Permanent() bool { return false }

// neitherPaid is what an action returns when one provider said nothing and the other one no.
func neitherPaid(lost error) error {
	return errors.Join(noReply{lost}, workflow.Permanent(ErrDeclined))
}
```

The whole is then not `IsPermanent`, in whatever order the two stand, and the next try and a reset send the old key again. Without the method the no speaks for both. No other try follows, a reset sends a new key, and the charge that got no reply may be made a second time.

The difference matters when a person later repeats a failed `Do`. After a definite no the call gets a new `CallKey`, so the provider looks at it as a new request. After any other failure it keeps the old key, so work that was done is not done again. [Recovery](recovery.md) shows this.

## Decide on a failure

The final failure is an ordinary error, and it is saved. The flow may handle it and go on:

<!-- snippet: examples/errors-and-retries/main.go#decide -->
```go
id, err := workflow.Do(ctx, "charge", charge, p, workflow.Retry(workflow.RetryPolicy{Attempts: 5, Initial: time.Second}))
var limit *LimitError
var call *workflow.CallError
switch {
case workflow.IsPermanent(err) && errors.Is(err, ErrDeclined): // refused, and no try before took the money
	return "ask for another card", nil
case workflow.IsPermanent(err) && errors.As(err, &limit):
	return fmt.Sprintf("offer to pay %d cents now", limit.Left), nil
case errors.As(err, &call):
	return "", fmt.Errorf("order %s: %d tries: %w", p.Order, call.Attempts, err)
}
```

A failed call returns a [*CallError](https://pkg.go.dev/github.com/ubgo/workflow#CallError): `Call()` is its place (`charge#0`), `Attempts` the tries it made, `Code()` its codes. The real error of the action does not get out, because a later process reads only what was saved: the text and the codes. So `errors.Is` finds your own errors only if you register them:

<!-- snippet: examples/errors-and-retries/main.go#sentinel -->
```go
var ErrDeclined = errors.New("card declined")

// LimitError says how much a card still allows.
type LimitError struct {
	Left int64 `json:"left"`
}

func (e *LimitError) Error() string { return fmt.Sprintf("only %d cents left on the card", e.Left) }
```

<!-- snippet: examples/errors-and-retries/main.go#codes -->
```go
codes := workflow.NewErrorCodes()
if err := codes.Register("payments/declined", ErrDeclined); err != nil {
	return nil, err
}
if err := workflow.RegisterErrorType[*LimitError](codes, "payments/limit"); err != nil {
	return nil, err
}
```

[Register](https://pkg.go.dev/github.com/ubgo/workflow#ErrorCodes.Register) is for one error value, and `errors.Is` finds it. [RegisterErrorType](https://pkg.go.dev/github.com/ubgo/workflow#RegisterErrorType) is for a type with data, and `errors.As` finds it with its fields, which are saved as JSON. A code is `namespace/name` and permanent. Hand the table to the run with [WithErrors](https://pkg.go.dev/github.com/ubgo/workflow#WithErrors), every time: also when you only read a run that failed before. A failure saved without the table gets no code later.

```text
  +0s: bank: card declined
  result: ask for another card <nil>
```

```text
  +0s: only 900 cents left on the card
  result: offer to pay 900 cents now <nil>
```

Every error that the package `workflow` exports, such as `ErrTimeout` or `ErrRunEnded`, and [IsPermanent](https://pkg.go.dev/github.com/ubgo/workflow#IsPermanent) work without registering anything.

## When the flow returns an error

Then the run ends as `failed`. Nothing repeats the function by itself: retries belong to the calls. The run has not ended for good, because a person can go on with it. Running the same id again is not enough: the failure is saved, so it comes back. To ask the provider again, reset the run from the call, see [Recovery](recovery.md). `RunInline` returns a [*RunError](https://pkg.go.dev/github.com/ubgo/workflow#RunError):

<!-- snippet: examples/errors-and-retries/main.go#runerror -->
```go
fmt.Fprintln(w, "  run:", failed.Status, "resumable:", failed.Resumable)
fmt.Fprintf(w, "  call: %q code: %q\n", failed.Call, failed.Code)
```

```text
  run: failed resumable: true
  call: "charge#0" code: ""
  result:  order o-7: 5 tries: charge#0: provider busy
```

`Call` names the failed call that ended the run. `Code` holds every code the error has, joined with `+`, for example `payments/declined+permanent`. Do not compare it with one code; ask `errors.Is`.

`errors.Is` alone is not enough before you take another card. It finds the decline also when an earlier try may have charged, and then the customer would pay twice. So the flow asks `IsPermanent` too, and in the other case returns the error for a person to look at.

The caller recognises a registered error too, long after the action returned it:

<!-- snippet: examples/errors-and-retries/main.go#caller -->
```go
id, err := workflow.RunInline(ctx, payFlow, p, workflow.WithErrors(codes), workflow.Clock(clk))
var ended *workflow.RunError
switch {
case workflow.IsPermanent(err) && errors.Is(err, ErrDeclined):
	fmt.Fprintln(w, "  tell bob: use another card")
case errors.As(err, &ended):
	fmt.Fprintln(w, "  tell the operator:", ended.Call, "failed")
case err == nil:
	fmt.Fprintln(w, "  paid:", id)
}
```

```text
the caller decides:
  +0s: bank: card declined
  tell bob: use another card
  codes: payments/declined+permanent
```

All of this works only if the flow returned the call's error as it is, or wrapped it with `%w`. With `%v`, `Call`, `Code` and `errors.Is` find nothing. A `*CallError` exists only inside the flow; outside, look for a `*RunError`.

## A plain job retries as a whole

A flow with no calls has nothing saved to keep, so its whole function can be repeated. That is [JobRetry](https://pkg.go.dev/github.com/ubgo/workflow#JobRetry):

<!-- snippet: examples/errors-and-retries/main.go#job -->
```go
return workflow.Define("report", func(ctx workflow.Ctx, month string) (string, error) {
	tries++
	fmt.Fprintln(w, "  build the report, try", tries)
	if tries < 3 {
		return "", errors.New("the database is busy")
	}
	return "report for " + month, nil
}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Initial: time.Minute}))
```

```text
  build the report, try 1
  build the report, try 2
  build the report, try 3
  result: report for may <nil>
```

From the first `Do`, `Run`, sleep or wait on, `JobRetry` no longer applies. Use `Retry` on the calls then.

## Panics

A panic in an action is a failed try, and the policy applies. A panic in the function itself, or in a `Go` branch, fails the run. The program goes on in both cases, and the error holds the panic and its stack.

## The errors you will meet

| Error | Cause | Fix |
|---|---|---|
| `ErrChanged` | the code no longer makes the calls the run saved | follow the rule in [Determinism](determinism.md); for a new version see [Versions](versions.md) |
| `ErrMisuse` | the library was used in a wrong way; the message says how | correct the code |
| `ErrDecode` | saved bytes do not fit the Go type that reads them; inside a run it comes with `ErrChanged` | keep the type readable, or raise the version |
| `ErrSecret` | a value marked as a secret would be saved | pass a reference, see [Secrets](secrets.md) |
| `ErrTimeout` | a try, a wait or the whole run took too long | raise the limit or retry; do not assume nothing was done |
| `ErrCancelled` | the run was cancelled; with `ErrTimeout` too when its own time limit did it | start a new run if the work is still wanted |
| `ErrWaiting` | `RunInline` can do no more now: the run waits for a signal or a sleep | give it `Answers`, or continue the run later, see [Waiting](waiting.md) |
| `ErrExists` | a run with this key exists | usually fine: use that run |
| `ErrKeyConflict` | the same key or run id with another input; it matches `ErrExists` too | use a new key for new work |
| `ErrRunEnded` | the run was found, but it has ended | nothing to send it any more; start a new run |
| `ErrNotFound` | no such run, or no such call in it | check the id and the store |
| `ErrNoDryRun` | a rehearsal reached work that cannot be rehearsed | add `DryRun` or `ReadOnly` to the action |
| `ErrUnknownSignal` | the flow does not list the signal | add it to `Accepts` in `Define` |
| `ErrSkipped` | the flow's limit is full, and it says `SkipWhenFull`; or you triggered a schedule with `SkipIfRunning` whose last run goes on | usually fine: the work was not started |

Workers, operators and the other modules have errors of their own. [Errors](../reference/errors.md) lists them all.

## Pitfalls

- **A retry written as a loop around `Do`.** Each round is a new request with a new `CallKey`. If the first reply was lost, the customer pays twice. Use `Retry`: it keeps the key.
- **A bare `err` check hides a no.** Handle the failures you know, and return the rest. A no that is an everyday answer, such as a declined card, is a result: the run is `done`. Return the error when a person must look or put something right, because only a `failed` run shows up in the list of failures.
- **Marking everything `Permanent`.** Then no try follows a network error, and a repeat is sent under a new key although the first may have worked.
- **Data in error text.** Error text is saved as it is, also in an encrypted store.
- **Comparing with your own error without a code.** `errors.Is` is then always false. `workflowtest.Check` writes a note about it in the test's log.

## Next

- [Secrets](secrets.md): what must not be saved.
- [Recovery](recovery.md): continue or repeat a failed run.
- [Waiting](waiting.md): sleeps, signals and their time limits.
