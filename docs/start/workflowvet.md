# workflowvet

On Thursday Bob writes a flow that sends reminders for open bills. It compiles, his test is green, and on Friday nothing goes out, as it should. On Monday half of the customers get their reminder, and then the run stops as [changed](../concepts/versions.md#a-changed-run): it went through a Go map, and after an hour's pause the map gave the names in another order. The compiler cannot know that a flow is run again from its top. `workflowvet` does. It reads your source, as `go vet` does, and tells you.

This page is about what it finds, what it cannot see, and the one file it keeps. [Testing flows](testing.md) is about the other half, tests. The code is in [examples/workflowvet](../../examples/workflowvet/main.go).

## Run it

```sh
go run github.com/ubgo/workflow/workflowvet/cmd/workflowvet@v0.3 ./...
```

There is nothing to install, and nothing is added to your module. This is Bob's flow:

<!-- snippet: examples/workflowvet/testdata/friday/main.go#flow -->
```go
var Remind = workflow.Define("remind", func(ctx workflow.Ctx, bills map[string]int) (string, error) {
	defer fmt.Println("reminders sent") // printed at each pause too
	if time.Now().Weekday() == time.Friday {
		return "not on a Friday", nil
	}
	for who, euros := range bills {
		if _, err := workflow.Do(ctx, "mail", mail, fmt.Sprintf("%s: please pay %d EUR", who, euros)); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "pause", time.Hour); err != nil {
			return "", err
		}
	}
	return "sent", nil
})
```

And this is what the tool says, after the path of the file:

<!-- snippet: examples/workflowvet/testdata/friday.txt -->
```text
friday/main.go:34:8: advice: a side effect in a defer runs every time the run pauses: make it a saved call, which runs once
friday/main.go:35:5: advice: a flow body reads the time (time.Now), which differs on its next pass: read it inside workflow.Run
friday/main.go:38:2: advice: saved calls made while ranging over a map come in another order on the next pass: sort the keys first
```

Each line names the place, what goes wrong there, and what to write instead. Bob puts the question about the day into a saved call, sorts the names, and drops the `defer`:

<!-- snippet: examples/workflowvet/main.go#flow -->
```go
return workflow.Define("remind", func(ctx workflow.Ctx, bills map[string]int) (string, error) {
	day, err := workflow.Run(ctx, "day", func(context.Context) (string, error) {
		return clk.Now().Weekday().String(), nil // asked once, then saved
	})
	if err != nil {
		return "", err
	}
	if day == time.Friday.String() {
		return "not on a Friday", nil
	}
	for _, who := range slices.Sorted(maps.Keys(bills)) {
		if _, err := workflow.Do(ctx, "mail", mail, fmt.Sprintf("%s: please pay %d EUR", who, bills[who])); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "pause", time.Hour); err != nil {
			return "", err
		}
	}
	return "sent", nil
})
```

The mail is an action, and it sends its [CallKey](../concepts/flows-and-calls.md#callkey-why-a-call-can-run-twice): a crash at the wrong moment does not write to Alice twice. Now the tool is silent. Why each of these matters is on the page [Decide only on what is saved](../concepts/determinism.md).

## Advice

Most findings are **advice**. They are printed, and the exit code is 0, because the tool cannot be sure: there are flows where the line is harmless. It advises on these:

- the flow decides on the clock, a random number, an environment variable or a variable of the package, also inside a helper function that it calls
- saved calls in a loop over a map
- a saved call in a `go` statement, which needs [`Go`](https://pkg.go.dev/github.com/ubgo/workflow#Go) or a [child](../concepts/children.md)
- a branch that uses the `Ctx` of the flow instead of its own, or a `Ctx` kept for later
- a `Timeout` on the `Define` of a flow that gives work back: the run is [cancelled in the middle of it](../concepts/giving-back.md#a-run-that-is-cancelled-gives-nothing-back)
- a branch whose `Future` is thrown away: its error is lost, and the run ends done. A race that reads the first result and leaves the others is fine
- a mail or a request in a `defer`, which runs at every pause
- a mutex that stays locked across a saved call
- the id of a call made from its place in a list, so that a longer list renames the calls
- a `RetryPolicy` that never tries again, and a `Retry` on a flow that has no calls

It also says when it cannot read something, for example a flow whose name is not a constant. Then it checks less of that flow. Options may be shared: it reads `retry := workflow.Retry(...)`, or a slice of options, when the variable is in the same package and is set once.

## Errors

Three things are **errors**, with exit code 1. They cost nothing today and a lot later, when runs already wait. Here are two of them in one flow:

<!-- snippet: examples/workflowvet/testdata/errors/main.go#flow -->
```go
var Order = workflow.Define("order", func(ctx workflow.Ctx, id uuid.NullUUID) (string, error) {
	if _, err := workflow.Do(ctx, "charge", Card{}, id); err != nil { // the type of another module
		return "", err
	}
	if _, err := workflow.Spawn(ctx, "parcels", Parcel, []string{"lamp", "bulb"}); err != nil { // nobody waits for it
		return "", err
	}
	return "ordered", nil
})
```

<!-- snippet: examples/workflowvet/testdata/errors.txt -->
```text
errors/main.go:36:50: the input holds github.com/google/uuid.NullUUID, which another module declares: an upgrade that adds a field to it stops every waiting run: copy it into a type of your own, or accept it with //workflowvet:frozen
errors/main.go:39:15: nobody waits on this Spawn's group, so its children are cancelled when the flow ends: add workflow.Detach(), wait on Done, or accept it with //workflowvet:cancel-at-close
```

- **A call whose input has a type of somebody else's module.** The input of a saved call must stay the same. If that module adds a field in its next version, every waiting run stops. Copy the fields you need into a type of your own.
- **Children that nobody waits for.** They are cancelled when the flow returns. Wait for them, or say `Detach`. A detached child that failed is still [reset through its parent](../concepts/children.md#a-child-that-takes-too-long).

If you know better, say so at the end of the call's line or on the line above it, with the comment that the message names, such as `//workflowvet:frozen`. A reader of the code then sees that it was a decision.

## The snapshot of your types

The third error needs a memory. This is what production runs, and saves for each bill:

<!-- snippet: examples/workflowvet/testdata/release1/main.go#type -->
```go
type Receipt struct {
	ID    string `json:"id"`
	Cents int    `json:"cents"`
}
```

At the release somebody wrote down the form of all saved types:

```sh
go run github.com/ubgo/workflow/workflowvet/cmd/workflowvet@v0.3 -types-update ./...
git add '*workflow.types.json'
```

That makes a small file `workflow.types.json` beside each package that defines flows. It is meant to be committed. In the next release `Cents` becomes a `string`. The code compiles and the tests are green, because every test starts with an empty store. The tool compares with the file:

<!-- snippet: examples/workflowvet/testdata/release2.txt -->
```text
release2/main.go:21:12: bill v1 out: cents was int and is now string: raise the flow's Version and keep the old body with its types, or keep the field
release2/main.go:22:12: bill v1 result write: cents was int and is now string: raise the flow's Version and keep the old body with its types, or keep the field
```

The runs that wait for their payment have saved a number, and the new code could not read it. The message names the two ways out: a new [version](../concepts/versions.md) with the old body and its old type kept, or a new field beside the old one.

- **A new field** in a result is no error: old data reads it as empty. In the *input* of a call it is one, unless its tag has `omitempty` or `omitzero`, because the input of a finished call must come out the same.
- **A field that is gone or has a new name** is an error. During a deploy, old and new workers read each other's data.
- **`-types-update` does not write over a break.** It fails with the same lines and leaves the file as it is. If no run of the old kind is left, accept the break by its name: `-accept "bill v1 out,bill v1 result write"`.
- **It speaks up when a version disappears** from the code, too. Look with [`Versions`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Versions) whether a run still needs it, and then accept it in the same way. A version that another body takes over with `UpgradeFrom` is not gone. Its types stay in the snapshot and are checked against the new body, until you take `UpgradeFrom` out, or say that none of its runs is left with `-accept "bill v1 in"`. A difference you accept there with `-types-update` is remembered.

Write the snapshot when you release, not with each commit. It should describe what production has.

## In CI

One step, before the tests:

```yaml
- run: go run github.com/ubgo/workflow/workflowvet/cmd/workflowvet@v0.3 ./...
```

| Exit code | Meaning |
|---|---|
| 0 | nothing, or only advice |
| 1 | at least one error |
| 2 | it could not check, for example because the code does not compile |

Do not let 2 pass as 0. If you want advice to fail the build too, fail when the step prints anything. As a library, [`workflowvet.Check`](https://pkg.go.dev/github.com/ubgo/workflow/workflowvet#Check) returns the findings, so you can write that rule in a Go test of your own.

## What it cannot see

A clean result does not prove that a flow is right.

- **Map keys that were collected and not sorted.** It sees a loop over the map, but not a loop over a slice that came from one.
- **What other packages do.** A function of another module that reads the clock inside is a black box.
- **Every side effect outside a call.** It knows the common ones in a `defer`, not a file you write in the middle of the flow.
- **An id used twice.** Two `Run` calls with the same id in one run are refused when they run, not here.
- **Generated files**, which it skips.
- **Whether the logic is right.**

So use two more things. [`workflowtest.Check`](testing.md) runs a flow to its end and then its function ten more times over the saved calls, which finds what only a run can show. And before a deploy, replay the saved histories of the last release on the new code, see [The check before a deploy](testing.md#the-check-before-a-deploy).

## Next

- [Testing flows](testing.md): `Check`, and the replay of saved histories.
- [Changing a flow](../concepts/versions.md): which change needs a new version.
- [Production](production.md): the order of a deploy.
