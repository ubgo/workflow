# Determinism

Maria's flow ships parcels: by bike before 18:00, by van after. At 17:30 it books a bike for parcel `p-1` and waits an hour for the pickup. When it continues, the function runs again from the top, reads the clock, sees 18:30 and wants a van. If that went through, one parcel would have two carriers.

The library stops the run instead. This page shows the rule that avoids it.

## The rule

**Decide only on the input and on the results of calls.** Everything else can differ on the next pass: the time, a random number, a database row, an environment variable, the order of a map, a variable that another goroutine changes.

This flow breaks the rule:

<!-- snippet: examples/determinism/main.go#wrong -->
```go
return workflow.Define("ship.wrong", func(ctx workflow.Ctx, p Parcel) (string, error) {
	id, carrier := "van", van
	if clk.Now().Hour() < 18 { // wrong: another answer on the next pass
		id, carrier = "bike", bike
	}
	label, err := workflow.Do(ctx, id, carrier, p)
	if err != nil {
		return "", err
	}
	if err := workflow.Sleep(ctx, "pickup", time.Hour); err != nil {
		return "", err
	}
	return label, nil
})
```

```text
  bike booked for p-1, key bike~h3626a70b10daa4ec#0
  workflow: the code no longer matches this run's history: new call van#0 while saved call bike#0 was not reached (the history must match the code exactly: raise the flow's Version and keep the old body for waiting runs)
  is ErrChanged: true
```

The fix is to read the clock in a [Run](https://pkg.go.dev/github.com/ubgo/workflow#Run). Its result is saved, so every pass sees 17:

<!-- snippet: examples/determinism/main.go#right -->
```go
return workflow.Define("ship", func(ctx workflow.Ctx, p Parcel) (string, error) {
	hour, err := workflow.Run(ctx, "hour", func(context.Context) (int, error) {
		return clk.Now().Hour(), nil
	}, workflow.ReadOnly())
	if err != nil {
		return "", err
	}
	id, carrier := "van", van
	if hour < 18 {
		id, carrier = "bike", bike
	}
	label, err := workflow.Do(ctx, id, carrier, p)
	if err != nil {
		return "", err
	}
	if err := workflow.Sleep(ctx, "pickup", time.Hour); err != nil {
		return "", err
	}
	return label, nil
})
```

```text
  bike booked for p-1, key bike~h3626a70b10daa4ec#0
  bike p-1 <nil>
```

The rule is only about code *between* calls. Inside an action or a `Run` function you may do anything.

## How a saved call is found again

When the function reaches a call, the library looks in the run's history for three things:

1. **The position**: the id, and how often this id was used before. The first `van` is `van#0`, the next is `van#1`.
2. **What it is**: a `Do` of the same action, a sleep, a wait for the same signal.
3. **The input**, for a `Do`. It is compared as JSON with sorted keys.

If all three match, the saved result is returned. If the position is new, the call runs, but only after every saved call was reached. Anything else stops the run.

So an id names a **place in the code**, and the item goes in the **input**:

<!-- snippet: examples/determinism/main.go#loop -->
```go
for _, p := range b.Parcels {
	if _, err := workflow.Do(ctx, "van", van, p); err != nil {
		return 0, err
	}
}
```

With the parcels `p-1`, `p-2` and `p-2` this prints:

```text
  van booked for p-1, key van~h3626a70b10daa4ec#0
  saved at van#0
  van booked for p-2, key van~h41b43c81de716b68#0
  saved at van#1
  van booked for p-2, key van~h41b43c81de716b68#1
  saved at van#2
```

Do not write `"van-1"`, `"van-2"` from the loop's index. The position already counts, and an index says nothing about which parcel it is. Loop over a slice in a fixed order. For a map, sort its keys first.

### Two equal inputs

`p-2` was in the list twice, and two vans were booked. Two calls with one id and an equal input are two requests: each runs once, and each has its own key (`#0` and `#1` above). If they are really two different items, put the item's own id in the input so that you can tell them apart.

The same is true for a `Do` that you call again because it failed: it is a second request with a new key, and after a lost reply it charges twice. Use [`Retry`](errors-and-retries.md#a-call-retries-not-the-flow), which keeps the key.

## When the code no longer fits

Then the run stops with [ErrChanged](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables), and its status is `changed`. The message names the first difference:

| Message | What happened |
|---|---|
| `new call van#0 while saved call bike#0 was not reached` | the code took another way, or a call was added, removed or moved |
| `van#0 was saved with another input (fields id)` | the same call is made with other data |
| `van#0 was saved as "send.van", the code now calls "send.truck"` | another action under the old id |
| `the flow returned while saved call bike#0 was not reached` | the code ended without a call it made before |

Nothing runs twice, and nothing new runs after a mismatch. The history is kept. Fix the code and continue the run; [Recovery](recovery.md) shows how. If the change was on purpose, because you deployed a new version of the flow, read [Versions](versions.md).

## Work side by side

Never start a goroutine that makes calls. Use [workflow.Go](https://pkg.go.dev/github.com/ubgo/workflow#Go), which gives each branch a `Ctx` of its own:

<!-- snippet: examples/determinism/main.go#go -->
```go
label := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { // its own ctx
	return workflow.Do(ctx, "van", van, p)
})
weight := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
	return workflow.Run(ctx, "weight", func(context.Context) (string, error) { return "2 kg", nil }) // ask the scales
})
a, err := label.Get(ctx)
if err != nil {
	return "", err
}
b, err := weight.Get(ctx)
if err != nil {
	return "", err
}
```

```text
  van p-3, 2 kg <nil>
```

A branch may use `Do`, `Run` and `Event`. An id inside a branch must be unique in the flow. Work that waits, such as a sleep or a signal, belongs in a [child run](children.md).

A saved call from a raw `go` statement is `ErrMisuse`. In a test every call is checked for this. Outside a test `RunInline` does not check, so do not count on the error.

Goroutines *inside* an action are fine. They make no saved calls.

### Do not compute for long in a branch

Put a long computation inside a `Run`, not in plain Go between calls. The library cannot see plain Go working, so it takes a pass where no call and no codec or store works for five seconds (the option [Grace](https://pkg.go.dev/github.com/ubgo/workflow#Grace)) as stuck. Then one of three things happens:

- The function already waits for something: the branch is left behind, and the next pass starts it again from its beginning. That pass comes with a signal, a timer or the next try of a call, and at the latest after a pause of a minute that grows to an hour. The worker logs a warning.
- The function wants to make a new call, while the branch has not yet come back to a call it saved earlier: the run stops as changed. The message says `waited 5s while no call ran`. Nothing in the code changed, so a new version does not help here: raise the grace and run it again. On a worker that is [`engine.Grace`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Grace), which also makes each stop longer: keep it below the stop time of your platform. For later runs, put the computation inside a `Run`, in a new version.
- The function is over, with a result or an error: the run waits for the branch, however long it takes, and the worker logs a warning with the error.

A branch that is blocked, such as on a channel that the function never closed, looks the same. In the third case its run then never ends, keeps its slot, and its error is not saved. So close the channel in a `defer`, which also runs when a call before it failed. To free a run that stands so, cancel it.

## Deferred functions

A flow that waits ends its goroutine, and Go then runs its deferred functions. So a `defer` runs on **every** pause, not only at the end:

<!-- snippet: examples/determinism/main.go#defer -->
```go
defer fmt.Fprintln(w, "  plain defer")
defer func() {
	_, _ = workflow.Run(ctx, "closed", func(context.Context) (bool, error) {
		fmt.Fprintln(w, "  saved call in a defer")
		return true, nil
	})
}()
if err := workflow.Sleep(ctx, "pickup", time.Hour); err != nil {
	return "", err
}
```

```text
  plain defer
  saved call in a defer
  plain defer
```

The first line is the pause for the sleep. The other two are the real end. A saved call in a defer is skipped while the run pauses, so it runs once.

Use a plain `defer` to release what this pass took: close a file, unlock a mutex. Never use it to notify somebody. If you hold a mutex over a call, unlock it with a `defer`; without one it stays locked after a pause.

## What the tools see

Two tools help you, and neither is a proof.

[workflowtest.Check](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#Check) runs a flow in a test, and then ten more times over its own history, with the branches in different orders. `go run github.com/ubgo/workflow/workflowvet/cmd/workflowvet@v0.3 ./...` reads the code.

| Mistake | `Check` | `workflowvet` |
|---|---|---|
| a random choice, or a counter outside the flow | yes, if it differs within the test | `math/rand` and `crypto/rand` yes; for a counter, only a package variable |
| `time.Now` in the flow | rarely: the test is over in a moment | yes, also through functions of the same package |
| a clock behind an interface or a field, as in the first example | rarely | no |
| calls made while ranging over a map | often | yes |
| map keys collected into a slice and not sorted | often | no |
| a call in a raw goroutine, or in a branch with its parent's `Ctx` | yes, unless it comes after the test is over | yes |
| a side effect in a `defer` | no | a function that takes a context, and common ones of the standard library such as `log.Println` and `http.Get`; not a function of your own that takes none |
| equal inputs to one keyed action | yes; `AllowEqual` when you mean it | a constant input in a loop |
| a feature flag or a setting that changes next week | no | an environment or package variable |
| a long computation in a branch | no | no |

A decision that neither finds is caught when it happens: the next pass makes another call than the saved one, the run stops as changed, and nothing is done twice. A side effect in a `defer`, or anywhere else between the calls, is caught by nobody: it happens again on every pass.

## Pitfalls

- **Logs repeat.** A log line in the flow is written on every pass. Use `Event` for a line that is kept once.
- **`err` is a result too.** A failed call returns the same error on every pass, so you may decide on it.
- **`ctx.Err()` and deadlines are not results.** Do not branch on them in a flow.
- **A `Run` id in a loop** fails with `ErrMisuse`, because `Run` has no input to tell two of them apart. Use a `Do`, or put the parcel's own name in the id.

## Next

- [Errors and retries](errors-and-retries.md): the errors you can decide on.
- [Versions](versions.md): how to change a flow while runs wait.
- [Testing](../start/testing.md): `Check` and the replay of saved runs.
