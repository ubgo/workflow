# Giving money back and asking again

Alice paid for a lamp, and then no courier had a driver. A reset [brings a failed run forward](recovery.md). This page is about the other way: the money goes back. And it is about the two questions that come with it: how long may a program ask a bank that does not answer, and under which key?

If you only want to look up what goes together, go to [the table](#what-goes-together).

## Undo what was done

For each step that worked, remember its undo. When a later step fails, run those undos, newest first: a **saga**.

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

The full program is in [examples/recovery](../../examples/recovery/main.go).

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

On a [worker](../start/workers.md), a failed run also keeps the `Key` it was started with. Cancel it first, and then start the new one under that key, or under another one when it was started with `KeepKey`: see [the table](#what-goes-together).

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

The refund *may* have been done, so the rule holds. But one more reset is allowed, as long as no later undo is done: **from the refund itself**. It goes out again under its own key, so a provider that did it the first time only repeats its answer, [for as long as it knows the key](#what-goes-together):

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

Both loops wait while a refund is **tried again**: one bank that is down holds up all behind it. When nobody may wait for another, give each refund a branch of [`Go`](children.md#two-things-side-by-side-go), and each call a `Timeout`:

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

## What goes together

Each rule below is right, and some of them are wrong beside each other. So look at everything you set for a call that moves money, not at one option.

| You want | Do this | Not together with |
|---|---|---|
| a late try never pays twice | an `Until` far below the time the provider knows a key, often a day | a **reset after that time**. The old key is a new request by then, and `undo.Run` gives back only one of the two. First ask the provider by the order's id, or let the action [look before it asks](../guides/payment-provider.md#after-the-provider-forgot) |
| a refund that is tried for weeks | a long `Until` with a `Max`, and an action that looks first what is back already | **the key alone**. The first refund may have worked and its answer was lost: days later the same key pays again. Only a whole refund is safe, at a provider that refuses a second one |
| no refund waits for another | a branch for each, and a [`Timeout`](https://pkg.go.dev/github.com/ubgo/workflow#Timeout) of a minute on each `Do` | **a call with no time limit**. A branch tries again only when every call under way has answered. Behind one bank that hangs, the others miss their own `Until` |
| no run hangs for ever | a `Timeout` on each `Wait`, an `Until` in each `Retry` | **a `Timeout` on `Define`**, or on the `Call` of a child that moves money, and a parent that ends before its children. Such a run is [cancelled where it stands](#a-run-that-is-cancelled-gives-nothing-back) |
| an `Until` that is the rest of a time | the rest as you work it out, and -1 when it is exactly 0. Below 0 the call has its first try and no second | **a rest of exactly 0**. With `Attempts` that means no end. With only a delay beside it, the run stops before it can give anything back. For no try at all, give a `Timeout` of -1 |
| few calls at a time to one bank | [`LimitBy`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.LimitBy) with [`ReleaseWhileWaiting`](https://pkg.go.dev/github.com/ubgo/workflow#ReleaseWhileWaiting), and an `Until` much longer than the queue | **`LimitBy` alone with a long `Until`**. A run keeps its place between two tries, so a few refunds that fail stop all others |
| to spare a bank that is down, or [hold one customer](schedules-and-limits.md#hold-the-payments-of-one-customer) | let the tries wait, or pause the flow for less than the `Until` | **a pause or a hold that is longer**. When it is lifted, each call that had its first try before fails without another one |
| somebody hears of a refund that does not get through | an [`engine.Hook`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Hook) whose `After` tells your team at the tenth try, and at a clear no | **a long `Until` alone**. Such a run is `waiting`, not `failed`, for weeks. With branches, even a clear no is returned only when the slowest has ended |
| `undo.Run` from a flow of its own | a `Retry` of an hour | **a `Retry` of weeks**. When `undo` needs a person, it says so at each try, and nobody reads it until the last one |
| a new run for the same order | [clear up each unknown call](../libraries/undo.md#before-you-undo) of the old one, since a cancelled run takes no reset. Then cancel it, and take another key, such as `order-45/2` | **the same key with [`KeepKey`](https://pkg.go.dev/github.com/ubgo/workflow#KeepKey)**. A cancelled run keeps it, so `Start` returns `ErrExists` with that run, which looks as if all were well |

On an engine, the preview of a reset names each payment of the run that would go out again under a key first sent a day ago or more. It does not name those of child runs: look at their own pages. No such note is no promise, since some providers forget a key sooner.

### A run that is cancelled gives nothing back

A cancel stops a run where it is, and no line of it runs any more. It does not matter who cancels: a person, its own `Timeout` on `Define`, the `Timeout` of a `Call`, or a parent that ended. So a refund that was between two tries is never tried again. The run takes no reset, and it is in no list of failures. What is left is [`undo.Run`](../libraries/undo.md), and for a refund of which nobody knows, a look at the bank.

## Pitfalls

- **An undo with no link.** The run does not know that the money went back. A reset from the courier is allowed, and the lamp is free.
- **An undo after an unknown failure.** A courier whose reply was lost may be on its way, and the refund would make its parcel a present. A charge can land after its refund too, when its try ran out of time: the refund must also stop it, say by the order's id. After a `NextKey` two charges have that id: refund by the receipt, or name the old one in `undo.Skip`. Where that matters, undo only when [`IsPermanent`](https://pkg.go.dev/github.com/ubgo/workflow#IsPermanent)`(err)` says that nothing was done, and otherwise return the error. [The payment guide](../guides/payment-provider.md#the-refund) shows it.
- **An undo that fails.** The money is still owed. Give it a `Retry` by the second line of the table, and join the errors.

## Next

- [Undo](../libraries/undo.md): give back what a run did after it has stopped.
- [Writing an action for a payment provider](../guides/payment-provider.md): keys, lost replies, and a refund that looks first.
- [Operations](../guides/operations.md): look before a reset, and undo a run that is done.
