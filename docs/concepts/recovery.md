# Recovery: a failed run is not over

On Friday Alice buys a lamp for 50.00. Her card is charged, she gets a mail, and then no courier has a driver. The run fails. On Monday there is a driver again. Somebody should finish Alice's order. They should not take her money twice.

A failed run keeps everything it did: the charge, the mail, and the answer of the courier. You fix the cause and start the run again **from the call you choose**. What came before stays.

<!-- snippet: examples/recovery/main.go#order -->
```go
// PlaceOrder takes the money, writes a mail and books the courier.
func PlaceOrder(charge, mail, courier workflow.Action[Order, string]) workflow.Flow[Order, string] {
	return workflow.Define("order.place", func(ctx workflow.Ctx, o Order) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "mail", mail, o); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "courier", courier, o)
	})
}
```

## The story

The bank and the courier of this example print each request, with the key they got from `workflow.CallKey(ctx)`. `courier.down` is what the courier answers instead of working. We run the order on Friday, and twice on Monday, each time with the same store and id, so it is one run.

<!-- snippet: examples/recovery/main.go#story -->
```go
place := PlaceOrder(charge, mail, courier)
try := func(what string, opts ...workflow.InlineOption) {
	fmt.Fprintln(w, what)
	opts = append(opts, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("order-42"))
	out, err := workflow.RunInline(ctx, place, order, opts...)
	if err != nil {
		out = err.Error()
	}
	fmt.Fprintln(w, "  =>", out)
}
courier.down = errors.New("no driver today")
try("friday")
courier.down = nil
try("monday, run it again")
try("monday, reset from the courier", workflow.ResetFrom("courier#0"))
```

<!-- snippet: examples/recovery/output.txt#story -->
```text
friday
  charge: key charge~h7e0e#0, done: charge-1
  mail: key none, done: mail-1
  courier: key courier~h7e0e#0, NO: no driver today
  => courier#0: no driver today
monday, run it again
  => courier#0: no driver today
monday, reset from the courier
  courier: key courier~h7e0e#0, done: courier-1
  => courier-1
```

The full program is in [examples/recovery](../../examples/recovery/main.go).

**Friday.** The courier call failed, and it has no `Retry`, so the run failed. The message begins with the name of the call: `courier#0` is the first call with the id `courier`. The same name is in the [`RunError`](https://pkg.go.dev/github.com/ubgo/workflow#RunError), as `Call`.

**Monday, run it again.** Nothing was sent. The failure of a call is saved like a result, so the function gets the same failure again. This is a **resume**. It is right in two cases: after you fixed an error in the flow's own code, after its last call, and for a run that [stopped as changed](versions.md#a-changed-run).

**Monday, reset.** [`ResetFrom`](https://pkg.go.dev/github.com/ubgo/workflow#ResetFrom)`("courier#0")` starts the next **attempt** of the run. The charge and the mail are kept, and the courier is asked again. Take the option away afterwards: a program that always passes it starts one more attempt each time it runs.

## What a reset does

A reset from a call keeps every call that began before it, and runs that call and everything after it again.

| Reset from | What runs again |
|---|---|
| `"courier#0"`, a call's name | that call and what came after it |
| `"~start"` | everything, or in a run that used [`ContinueAsNew`](waiting.md#runs-that-live-for-months) everything since the last one |
| `"~body"` | a plain job, which has no saved calls to choose from |

- **The input stays.** A reset never changes what the run was started with. To correct the order itself, start a new run.
- **Kept calls are not asked again** when they are over, whether they worked or failed. One that waits goes on waiting. One between two tries, or cut off by a crash, goes on too: its next try is made, and the plan of the reset names it.
- **Signals are not lost.** If a wait runs again, it gets the answer that it took the last time. Bob does not have to approve twice.
- **Children start again**, each from its first line, when the `Call` or `Spawn` that made them runs again. See [Children](children.md#when-a-child-failed).
- **Where to begin**, the admin page says, and `workflow reset` with the run's id alone, and `history.ResetPoints`: at the failed call, or at the `Spawn` of a failed child, with `KeepDone`, so that the children that are done stay. So also for a child with `Detach`, and when the parent waits or is done. Once all children of the `Spawn` have ended, a reset of one alone is refused, unless the parent was cancelled, went on with `ContinueAsNew` or was deleted. Once the [retention](../start/production.md#retention) deleted that generation, start a new run. Work that must be repaired alone is [a flow started inside a `Do`](children.md#a-child-that-takes-too-long).
- **The old attempt stays in the history**, so you can see later what happened.

A run that is done can be reset too. A cancelled one cannot, and one that gave something back [only goes forward](giving-back.md#after-a-refund-a-run-only-goes-forward).

## Which key a call sends

Look what happens when we reset the same order from its start:

<!-- snippet: examples/recovery/main.go#start -->
```go
try("reset from the start", workflow.ResetFrom("~start"))
```

<!-- snippet: examples/recovery/output.txt#start -->
```text
reset from the start
  charge: key charge~h7e0e#0 again, the answer is still charge-1
  mail: key none, done: mail-2
  courier: key courier~h7e0e#0 again, the answer is still courier-1
  => courier-1
```

The charge was asked again and Alice still paid once, because the request had the **same key** as on Friday. Every `Do` gets its key from [`CallKey`](https://pkg.go.dev/github.com/ubgo/workflow#CallKey). It is made from the run, the call's id and its input, so it is the same at each try, on each machine and after each reset. A payment provider that takes such a key gives back its first answer instead of charging again.

The mail server takes no key. Alice got a second mail.

> **A reset can repeat an effect that does not use its key.** The library runs the calls again, and it cannot know what the other side did. Before you reset, look at each call from the reset point on, and ask: does it send its key? Does the provider still remember it? Many forget a key after a day or so. If not, what happens when this is done twice?

A call gets a **new** key in these cases:

- **Its input changed**, because an earlier call ran again and gave another answer. It is another request.
- **It ended with a definite no.** Alice's card was declined. A provider remembers that answer under the key too, and would repeat it for ever. So when the action marks its error as [`Permanent`](https://pkg.go.dev/github.com/ubgo/workflow#Permanent), a reset gives the call a new key. Note the `~d1`:

<!-- snippet: examples/recovery/main.go#declined -->
```go
charge.down = workflow.Permanent(errors.New("card declined"))
_, err := workflow.RunInline(ctx, place, order, opts...)
fmt.Fprintln(w, "  =>", err)

charge.down = nil // Alice's bank raised her limit
out, err := workflow.RunInline(ctx, place, order, append(opts, workflow.ResetFrom("charge#0"))...)
fmt.Fprintln(w, "  =>", out)
```

<!-- snippet: examples/recovery/output.txt#declined -->
```text
charge: key charge~h5e06#0, NO: card declined
=> charge#0: card declined
charge: key charge~h5e06#0~d1, done: charge-1
mail: key none, done: mail-1
courier: key courier~h5e06#0, done: courier-1
=> courier-1
```

- **It is a `Run`.** A `Run` has no input that says what was asked, so its key is new after every reset. Put a payment in a `Do`.

A card that was declined may pay after a reset. If Alice paid with a second card after the first one was declined, a reset from the first card can charge it too: the flow then never comes to the second card again, and its charge stands. So let the action ask the provider first whether the order is paid, by any card.

An error that is not marked `Permanent` means "nobody knows": the reply may have been lost after the money was taken. The key then stays the same, which is what protects Alice. So mark only what the provider really refused.

One refusal does not move the key: when an older attempt of the run did the work under this very key. The provider took the charge on Friday, forgot the key by Monday, and then said no. A new key could charge a second time, so the key stays, and the preview says "charge#0 was done in attempt 1 and refused in attempt 2". The same holds when the refusal came from an action that sends no key, as after a release that changed the provider: it says nothing of what was sent under the key. And it holds when the older attempt was pruned and its line cannot rule the charge out. The flow then hears that an earlier attempt, whose history was deleted, may have done it, and `IsPermanent` is false. Ask the provider which holds. If Friday's charge is not there, `NextKey` gives the call a new key.

After `NextKey`, a no to the new request says nothing of the old one: the flow hears `IsPermanent`, even when Friday's charge stands. So settle the old charge first: a refund by the order's id may give back both, and `undo.Run` the old one again. On a `Call`, it also says yes to all that the old child did until the reset is made. A child that still runs may charge between your look at the plan and the reset, and then it charges twice. The same goes for a reset without `NextKey` when the child's action sends no key. So give the `Mark` of the plan back in `ResetRequest.Seen`: the reset is refused when anything it showed has changed. The admin page and the command line do.

> **A child that still runs can do a thing twice.** The reset asks it to stop, but a charge that is under way goes through. Then the same child starts again. If its action sends no key, the card is charged a second time, and nobody is asked. The mark cannot help, because this happens after the reset. The preview says it first, and `StillRunning` of the plan counts such children. So cancel the child, or wait until it ends, and look again. This holds just as much for a program that resets with no mark: let it look at `StillRunning` before it resets.

When the run ends on a permanent error, that no or another one, its own error names the old charge, and `undo` knows it too. An action that sends no key is different: its error does say "but an earlier attempt did it".

## A plain job

A flow with no saved calls has nothing to go on from. Running it again returns the failure it had, and does no work. `"~body"` runs the whole function again:

<!-- snippet: examples/recovery/main.go#job -->
```go
tries := 0
report := workflow.Define("report", func(ctx workflow.Ctx, day string) (string, error) {
	if tries++; tries == 1 {
		return "", errors.New("the disk is full")
	}
	return "report of " + day, nil
})
saved := []workflow.InlineOption{workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("report-1")}
_, err := workflow.RunInline(ctx, report, "monday", saved...)
fmt.Fprintln(w, err)
_, err = workflow.RunInline(ctx, report, "monday", saved...)
fmt.Fprintln(w, err)
out, err := workflow.RunInline(ctx, report, "monday", append(saved, workflow.ResetFrom("~body"))...)
fmt.Fprintln(w, out)
```

<!-- snippet: examples/recovery/output.txt#job -->
```text
the disk is full
the disk is full
report of monday
```

This is safe for a job that makes one request. A plain job has one key and one answer for all it does. Say it charges, and the courier then says no with `Permanent`. That no speaks for the charge too, so the job counts as one that did nothing, and a reset may charge again under a new key. Make each request a `Do`: then the reset from the courier keeps the charge.

## Undo what was done

A run can also go the other way: back. A flow that fails at the courier may return the money itself, and from then on its run only goes forward. [Giving money back and asking again](giving-back.md) shows how. Read it before you write a refund.

## Pitfalls

- **Running it again and hoping.** A failed call keeps its failure. Use `ResetFrom` with the name in the message; of two, as in `flight#0: book#0: airline down`, the first.
- **A decline without `Permanent`.** After the reset the old key goes out, and the provider repeats its old no.
- **`Permanent` on a lost connection.** The next key is new, and the customer may pay twice.
- **A new run while the old one still works.** A child that it left behind, with `Detach` or after a time limit, may still charge. Wait until it ends, or cancel it.

## Next

- [Giving money back and asking again](giving-back.md): the way back, and which settings of a payment go together.
- [Errors and retries](errors-and-retries.md): what a call does by itself before the run fails.
- [Versions](versions.md): when the code changed since the run started.
- [Children](children.md): resetting a parent and its children.
