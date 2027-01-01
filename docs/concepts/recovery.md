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
- **Kept calls are not asked again**, whether they worked, failed or wait.
- **Signals are not lost.** If a wait runs again, it gets the answer that it took the last time. Bob does not have to approve twice.
- **Children start again**, each from its first line, when the `Call` or `Spawn` that made them runs again. See [Children](children.md#when-a-child-failed).
- **Where to begin**, the admin page says, and `workflow reset` with the run's id alone, and `history.ResetPoints`: at the failed call, or at the `Spawn` of a failed child, with `KeepDone`, so that the children that are done stay. So also for a child with `Detach`, and when the parent waits or is done. Once all children of the `Spawn` have ended, a reset of one alone is refused, unless the parent was cancelled, went on with `ContinueAsNew` or was deleted. Once the [retention](../start/production.md#retention) deleted that generation, start a new run. Work that must be repaired alone is [a flow started inside a `Do`](children.md#a-child-that-takes-too-long).
- **The old attempt stays in the history**, so you can see later what happened.

A run that is done can be reset too. A cancelled one cannot, and one that gave something back [only goes forward](#after-a-refund-a-run-only-goes-forward).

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

Sometimes the flow should give the money back itself. For each step that worked, remember its undo. When a later step fails, run those undos, newest first: a **saga**.

<!-- snippet: examples/recovery/main.go#saga -->
```go
// Refund says which charge goes back, by its receipt: an order may have more than one.
type Refund struct {
	Charge string `json:"charge"`
	Cents  int64  `json:"cents"`
}

// PlaceOrUndo gives the money back when no courier comes.
func PlaceOrUndo(charge, courier workflow.Action[Order, string], refund workflow.Action[Refund, string]) workflow.Flow[Order, string] {
	return workflow.Define("order.undo", func(ctx workflow.Ctx, o Order) (string, error) {
		var undo []func() error // newest last

		receipt, err := workflow.Do(ctx, "charge", charge, o)
		if err != nil {
			return "", err // nothing to undo yet
		}
		charged, _ := workflow.LastCall(ctx)
		undo = append(undo, func() error {
			_, err := workflow.Do(workflow.Compensating(ctx, charged), "refund", refund, Refund{receipt, o.Cents})
			return err
		})

		label, err := workflow.Do(ctx, "courier", courier, o)
		if err != nil { // a real flow asks workflow.IsPermanent first: the courier may have been booked
			for i := len(undo) - 1; i >= 0; i-- {
				err = errors.Join(err, undo[i]())
			}
			return "", err
		}
		return label, nil
	})
}
```

Two calls link a refund to its charge. [`LastCall`](https://pkg.go.dev/github.com/ubgo/workflow#LastCall) names the call that was just made. [`Compensating`](https://pkg.go.dev/github.com/ubgo/workflow#Compensating) gives a `ctx` whose calls are saved as "this gives that back". Both work for a `Do`, a `Run` and a `Call`, but not for a `Spawn`: each of its children undoes its own work. The link matters when somebody wants to reset this run.

### After a refund, a run only goes forward

On Monday there is a driver again. A reset from the courier would keep the charge and send the lamp. But the money went back on Friday, so Alice would get it for nothing. The run knows this from the link, and refuses:

<!-- snippet: examples/recovery/output.txt#saga -->
```text
friday
  charge: key charge~h1079#0, done: charge-1
  courier: key courier~h1079#0, NO: no driver today
  refund: key refund~habef#0, done: refund-1
  => courier#0: no driver today
monday, reset from the courier
  => workflow: misuse: a run only goes forward once something of it was given back: refund#0 gave back charge#0, and this reset would give it back a second time or forget that it was. What the run did: charge#0 given back by refund#0, courier#0 may stand. Ways on: start a new run, with a new RunIDOf; a new run sends again what still stands, or may: courier#0. To give that back instead, call undo.Run on this one: it passes over what was given back, and asks about what nobody knows
a new run
  charge: key charge~h1079#0, done: charge-2
  courier: key courier~h1079#0, done: courier-1
  => courier-1
```

The rule has two halves. A run in which something was given back, or may have been, takes no reset that would **do the given-back thing again**, and none that would **forget that it was given back**. So neither the courier nor the charge is a place to start from any more. The refused reset changed nothing. The message says what was given back, what may still stand, and how to go on. In code, [`errors.As`](https://pkg.go.dev/errors#As) with a [`*journal.ForwardError`](https://pkg.go.dev/github.com/ubgo/workflow/journal#ForwardError) gives you the same as fields.

If Alice still wants the lamp, **start a new run**, with an id of its own. It rightly charges her again: her first payment went back. The full keys, which this page cuts, name the run, so the bank saw a new request and answered `charge-2`.

Look at the whole old run first. **A new run does everything again, also what still stands.** The end of the message lists it. Here it names the courier, because a call that failed without a clear no may have booked something. When a run's error says `may still stand`, [ask `undo.Plan` first](../libraries/undo.md#an-error-says-may-still-stand). Say an order pays three sellers, and only the third payment was given back. A new run pays the first two a second time. Two things protect you:

- Give back everything when you give back something, as the loop above does.
- For a payment that must never be made twice, send the provider an id from your own data as well, such as the order and the seller. Before you pay, look for a payment with that id that was not given back. The key cannot do this, because a new run has new keys.

On a [worker](../start/workers.md), a failed run also keeps the `Key` it was started with. Cancel it first, and then start the new one under that key.

The rule is about every effect, not only money. You can still **resume** such a run, reset it from a call that came after the last undo, and reset a run whose undo never started.

### Nobody knows whether the money went back

Here the connection broke while the refund was sent. Perhaps Alice has her money, perhaps not:

<!-- snippet: examples/recovery/output.txt#unknown -->
```text
friday
  charge: key charge~h1079#0, done: charge-1
  courier: key courier~h1079#0, NO: no driver today
  refund: key refund~habef#0, NO: the connection broke
  => courier#0: no driver today, and refund#0: the connection broke
monday, reset from the courier
  => workflow: misuse: a run only goes forward once something of it was given back: refund#0 may have given back charge#0, and this reset would forget that. What the run did: charge#0 may have been given back by refund#0, courier#0 may stand. Ways on: reset from refund#0, which sends it again under its own key; or start a new run, with a new RunIDOf, but first ask the provider what became of charge#0; a new run sends again what still stands, or may: charge#0, courier#0. To give that back instead, call undo.Run on this one: it passes over what was given back, and asks about what nobody knows
```

The refund *may* have been done, so the rule holds. But one more reset is allowed, as long as no later undo is done: **from the refund itself**. It goes out again under its own key, so a provider that did it the first time only repeats its answer:

<!-- snippet: examples/recovery/output.txt#settled -->
```text
reset from the refund
  refund: key refund~habef#0, done: refund-1
  => courier#0: no driver today
a new run
  charge: key charge~h1079#0, done: charge-2
  courier: key courier~h1079#0, done: courier-1
  => courier-1
```

Now the refund is certain. The run still ended with the courier's error, since no lamp was sent, and a new run could follow.

It has to be **the same refund**: the same input, sent by the same action. If the new release refunds through another bank, that bank never saw the key and would pay Alice a second time. So the run stops as changed before anything is sent, and the message names both actions. Keep the old action for such runs, or ask the first bank and finish by hand.

- **Do not start the new run before the refund is certain.** If the money did not go back, Alice would pay for two lamps.
- **No reset sends a refund again that has no key.** A `Retry` does, and so does a worker after a crash, so let the refund send its key. Without one, look at the provider's page. If the money did not go back, send it by hand.
- **A refund that is done is not made again**, also not when you reset from it.
- **A child that gave back its own work and then failed** blocks each reset of its call in the parent, also one with `NextKey`. The way on is a new run of the parent.

### One refund fails and the next one works

Say an order holds a seat and charges a card, and both must go back. The bank is closed, so the refund fails. Should the flow still free the seat? Decide it before you write the loop:

| The loop | When a refund failed | Good when |
|---|---|---|
| goes on and joins the errors, as above | no reset can repair the run once a later undo is done, because the reset would do that one twice. Cancel the run and let [`undo.Run`](../libraries/undo.md) finish it: it gives back what is left, and only that | what comes next can do without the failed one |
| stops at the first error and returns it | reset from the failed refund: it goes out again, and then the rest | the order of the undos matters, or you have no undo actions |

Both loops wait while a refund is **tried again**: one bank that is down holds up all behind it, for days with a long `Until`. When nobody may wait for another, give each refund a branch of [`Go`](children.md#two-things-side-by-side-go):

<!-- snippet: examples/recovery/branches.go#branches -->
```go
// giveBack makes every undo in a branch of its own, so none waits for another.
func giveBack(ctx workflow.Ctx, undo []func(workflow.Ctx) error) error {
	var branches []*workflow.Future[bool]
	for _, u := range undo {
		branches = append(branches, workflow.Go(ctx, func(ctx workflow.Ctx) (bool, error) { return true, u(ctx) }))
	}
	var err error
	for _, b := range branches { // only when all have begun
		_, failed := b.Get(ctx)
		err = errors.Join(err, failed)
	}
	return err
}
```

Here the hotel's bank is down for two days:

<!-- snippet: examples/recovery/output.txt#branches -->
```text
called off, one after another:
  ferry is paid back after 49h0m0s
  cabin is paid back after 49h0m0s
  hotel is paid back after 49h0m0s
called off, each in a branch:
  ferry is paid back after 0s
  cabin is paid back after 0s
  hotel is paid back after 49h0m0s
```

Each undo passes the `ctx` of its branch to `Compensating`, and each refund has an id of its own, such as `refund-hotel`. A branch makes no `Call`, so children stay in a loop. The order is chance, so when one has failed for good, do not count on a reset: take `undo.Run`. It goes one by one and stops at an undo that fails. To do the others first, name that charge in `Skip`. It stands until you call again without.

When nobody knows whether the refund worked, `undo.Run` refuses and names the charge. Ask the bank. If the money is back, name the charge in [`undo.Skip`](https://pkg.go.dev/github.com/ubgo/workflow/undo#Skip) and call it again. If it is not, send the refund by hand first, and then do the same.

**The work of a `Spawn`** cannot be linked. To give back what a finished child did, make an ordinary `Call` or `Do` with a reference of your own in its input. The run does not know what this call is for. So three things are up to you. The error of the run still says that the work may still stand. A reset may go back over the refund, so make its key [from the id of the charge](../libraries/update.md#while-slow-work-goes-on). And before `undo.Run`, name both the refund and the charge in `undo.Skip`: with the refund alone, the money is paid back a second time.

To look before a reset, and to undo a run that is done, see [Operations](../guides/operations.md).

## Pitfalls

- **Running it again and hoping.** A failed call keeps its failure. Use `ResetFrom` with the name in the message; of two, as in `flight#0: book#0: airline down`, the first.
- **A decline without `Permanent`.** After the reset the old key goes out, and the provider repeats its old no.
- **`Permanent` on a lost connection.** The next key is new, and the customer may pay twice.
- **An undo with no link.** The run does not know that the money went back. A reset from the courier is allowed, and the lamp is free.
- **A new run while the old one still works.** A child that it left behind, with `Detach` or after a time limit, may still charge. Wait until it ends, or cancel it.
- **An undo after an unknown failure.** A courier whose reply was lost may be on its way, and the refund would make its parcel a present. A charge can land after its refund too, when its try ran out of time: the refund must also stop it, say by the order's id. Where that matters, undo only when [`IsPermanent`](https://pkg.go.dev/github.com/ubgo/workflow#IsPermanent)`(err)` says that nothing was done, and otherwise return the error. [The payment guide](../guides/payment-provider.md#the-refund) shows it.
- **An undo that fails.** The money is still owed. Give refunds a generous `Retry`, each in [a branch of its own](#one-refund-fails-and-the-next-one-works), and join the errors.

## Next

- [Errors and retries](errors-and-retries.md): what a call does by itself before the run fails.
- [Versions](versions.md): when the code changed since the run started.
- [Children](children.md): resetting a parent and its children.
