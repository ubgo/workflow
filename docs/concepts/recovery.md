# Recovery: a failed run is not over

On Friday Alice buys a lamp for 50.00. Her card is charged, she gets a mail, and then no courier has a driver. The run fails. On Monday there is a driver again. Somebody should finish Alice's order. They should not take her money twice.

A failed run keeps everything it did: the charge, the mail, and the answer of the courier. You fix the cause and start the run again **from the call you choose**. What came before that call stays as it is.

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

The bank and the courier of this example print each request, with the key they got: the action reads it with `key, _ := workflow.CallKey(ctx)` and sends it along. `courier.down` is what the courier answers instead of working. We run the order on Friday, and twice on Monday. Every run has the same store and the same id, so it is the same run each time.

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

**Monday, run it again.** Nothing was sent. The failure of a call is saved like a result, so the function gets the same failure again. This is called a **resume**: the run goes on over what it has. It is right in two cases: after you fixed an error in the flow's own code, after its last call, and for a run that [stopped as changed](versions.md#a-changed-run).

**Monday, reset.** [`ResetFrom`](https://pkg.go.dev/github.com/ubgo/workflow#ResetFrom)`("courier#0")` starts the next **attempt** of the run. The charge and the mail are kept, and the courier is asked again. Take the option away afterwards: a program that always passes it starts one more attempt each time it runs.

## What a reset does

A reset from a call keeps every call that began before it, and runs that call and everything after it again.

| Reset from | What runs again |
|---|---|
| `"courier#0"`, a call's name | that call and what came after it |
| `"~start"` | everything |
| `"~body"` | a plain job, which has no saved calls to choose from |

- **The input stays.** A reset never changes what the run was started with. To correct the order itself, start a new run.
- **Kept calls are not asked again**, whether they worked, failed or wait.
- **Signals are not lost.** If a wait runs again, it gets the answer that it took the last time. Bob does not have to approve twice.
- **Children start again**, each from its first line, when the `Call` or `Spawn` that made them runs again. See [Children](children.md#when-a-child-failed).
- **The old attempt stays in the history**, so you can see later what happened.

A run that is done can be reset too. A cancelled one cannot.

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

An error that is not marked `Permanent` means "nobody knows": the reply may have been lost after the money was taken. The key then stays the same, which is what protects Alice. So mark only what the provider really refused.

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

## Undo what was done

Sometimes nobody wants to wait until Monday. The flow should give the money back by itself. For each step that worked, remember how to undo it. When a later step fails, run those undos, newest first. This is known as a **saga**.

<!-- snippet: examples/recovery/main.go#saga -->
```go
// PlaceOrUndo gives the money back when no courier comes.
func PlaceOrUndo(charge, courier, refund workflow.Action[Order, string]) workflow.Flow[Order, string] {
	return workflow.Define("order.undo", func(ctx workflow.Ctx, o Order) (string, error) {
		var undo []func() error // newest last

		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err // nothing to undo yet
		}
		charged, _ := workflow.LastCall(ctx)
		undo = append(undo, func() error {
			_, err := workflow.Do(workflow.Compensating(ctx, charged), "refund", refund, o)
			return err
		})

		label, err := workflow.Do(ctx, "courier", courier, o)
		if err != nil {
			for i := len(undo) - 1; i >= 0; i-- {
				err = errors.Join(err, undo[i]())
			}
			return "", err
		}
		return label, nil
	})
}
```

Two calls make the link between a refund and its charge. [`LastCall`](https://pkg.go.dev/github.com/ubgo/workflow#LastCall) names the call that was just made. [`Compensating`](https://pkg.go.dev/github.com/ubgo/workflow#Compensating) gives a `ctx` whose calls are saved as "this undoes that". Both work for a `Do`, a `Run` and a `Call`. They do not work for a `Spawn`: each of its children undoes its own work. When a `Call` was undone, a later reset starts a new child with new keys. It changes nothing about how the refund runs. It matters later, when somebody resets this run:

<!-- snippet: examples/recovery/output.txt#saga -->
```text
friday
  charge: key charge~h1079#0, done: charge-1
  courier: key courier~h1079#0, NO: no driver today
  refund: key refund~h1079#0, done: refund-1
  => courier#0: no driver today
monday, reset from the courier
  => workflow: misuse: the reset would be moved from courier#0 to charge#0: refund#0 undid charge#0, and this reset would forget it; from there on the flow runs again (last time: charge#0, courier#0, refund#0). Nothing was changed: to do that, use ResetFrom("charge#0")
reset from the charge
  charge: key charge~h1079#0~d1, done: charge-2
  courier: key courier~h1079#0, done: courier-1
  => courier-1
```

We asked for a reset from the courier. That would have kept the charge and forgotten its refund, and a lamp would go out that nobody paid for. The run knows that the charge was given back, so the reset has to start there. It would take Alice's money again, so **`RunInline` does not do it on its own**: it changes nothing, and names the reset that does it. We said yes with `ResetFrom("charge#0")`. The new charge has a new key, because the old one would only bring back the payment that was refunded. Without the link the lamp would have been free.

What if the refund itself had no clear end? Here the connection broke while it was sent. Perhaps Alice has her money, perhaps not. Then the reset is refused:

<!-- snippet: examples/recovery/output.txt#unknown -->
```text
friday
  charge: key charge~h1079#0, done: charge-1
  courier: key courier~h1079#0, NO: no driver today
  refund: key refund~h1079#0, NO: the connection broke
  => courier#0: no driver today, and refund#0: the connection broke
monday, reset from the courier
  => workflow: misuse: nobody knows whether refund#0 undid charge#0: check the provider, and reset from charge#0 with NextKey("charge#0") when it was undone, or from courier#0 with KeepCompensated("charge#0") when it was not; or reset from refund#0 so it runs again under its own key
```

This is a question for a person: look at the provider's page. The message names three ways on:

- **The money went back.** [`NextKey`](https://pkg.go.dev/github.com/ubgo/workflow#NextKey)`("charge#0")` beside `ResetFrom("charge#0")` charges again under a new key.
- **The money did not go back.** [`KeepCompensated`](https://pkg.go.dev/github.com/ubgo/workflow#KeepCompensated)`("charge#0")` beside `ResetFrom("courier#0")` keeps the charge and goes on from the courier. If you are wrong, the lamp goes out unpaid.
- **Send the refund again** under its own key, when the refund sends its `CallKey` to a provider that still knows it. Here you need not know what happened, so we take this one. Then the refund is certain, and the order can start again from its charge:

<!-- snippet: examples/recovery/output.txt#settled -->
```text
reset from the refund
  refund: key refund~h1079#0, done: refund-1
  => courier#0: no driver today
reset from the charge
  charge: key charge~h1079#0~d1, done: charge-2
  courier: key courier~h1079#0, done: courier-1
  => courier-1
```

A preview of a reset, and undoing a run that is already done, come with the page "Operations".

## Pitfalls

- **Running it again and hoping.** A failed call keeps its failure. Use `ResetFrom` with the name in the message. A child's failure shows two, as in `flight#0: book#0: airline down`: take the first, which is the parent's own call.
- **A decline without `Permanent`.** After the reset the old key goes out, and the provider repeats its old no.
- **`Permanent` on a lost connection.** The next key is new, and the customer may pay twice.
- **An undo with no link.** A later reset keeps an effect that is gone.
- **A reset from the start to be safe.** It runs the most calls again. Start from the call that failed.
- **An undo after an unknown failure.** A courier whose reply was lost may be on its way, and the refund would make its parcel a present. Where that matters, undo only when [`IsPermanent`](https://pkg.go.dev/github.com/ubgo/workflow#IsPermanent)`(err)` says that nothing was done, and otherwise return the error. [The payment guide](../guides/payment-provider.md#the-refund) shows it.
- **An undo that fails.** The money is still owed. Give refunds a generous `Retry`, and join the errors as above, so the message shows both.

## Next

- [Errors and retries](errors-and-retries.md): what a call does by itself before the run fails.
- [Versions](versions.md): when the code changed since the run started.
- [Children](children.md): resetting a parent and its children.
