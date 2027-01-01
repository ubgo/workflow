# Undo

Alice booked a trip for 120 euros. The run is done: the card was charged, seat 12A was booked, and a mail wished her a good trip. An hour later she sees that she picked the wrong day. The run did nothing wrong, so there is no error to repair.

For one trip, Bob could give back the money and free the seat by hand. For the 400 trips of a wrong import he needs the package [`undo`](https://pkg.go.dev/github.com/ubgo/workflow/undo): it reads what a run did, and takes it back, newest first.

This is for a run that has **stopped**. A flow that notices a problem while it runs should give things back itself, see [Undo what was done](../concepts/recovery.md#undo-what-was-done).

## An action that can be taken back

The action that did the work also knows how to undo it. Give it two more methods:

<!-- snippet: examples/undo/main.go#action -->
```go
var errNoKey = errors.New("called outside a flow, so there is no key")

// Card charges a card, and can give the money back.
type Card struct{}

func (Card) Name() string { return "card.charge" }
func (Card) Keyed() bool  { return true } // the bank gets workflow.CallKey

// Run implements workflow.Action. It returns the bank's receipt.
func (Card) Run(ctx context.Context, t Trip) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errNoKey
	}
	return "receipt-" + t.ID, request(key, "bank: took %d EUR\n", t.Euros)
}

// CanUndo and Undo make it an undo.Undoer.
func (Card) CanUndo() bool { return true }

func (Card) Undo(ctx context.Context, t Trip, receipt string) error {
	key, ok := workflow.CallKey(ctx) // the undo's own key: it may run twice too
	if !ok {
		return errNoKey
	}
	return request(key, "bank: gave back %d EUR of %s\n", t.Euros, receipt)
}
```

`Undo` gets the input of the call and its saved result, here the bank's receipt. `CanUndo` lets an action say no, for example when the settings for refunds are missing.

Both may run twice, after a crash. So both send [`workflow.CallKey`](https://pkg.go.dev/github.com/ubgo/workflow#CallKey) to the bank, and an undo has a key of its own. (`request` prints in place of a real request.)

## Before you undo

First let the run learn what happened, then cancel it if it could go on, then undo.

| The run | Do this first | Why |
|---|---|---|
| is still working, or waits | let it finish, or end it by a signal that the flow waits for. Cancel it only when you cannot wait | after a cancel, a paying call that is between two tries is never asked again. Nobody knows whether it paid, and `undo` refuses it until you have asked the provider and named it in `Skip` |
| failed or changed | clear up each call of which nobody knows what became, see below. Then cancel the run, unless it is done by now | the undo may still need the answer to such a call. And a run that is not cancelled keeps its key, so no new run of the same order can start |
| done or cancelled | nothing | it is over |

**A failed call of which nobody knows what became.** If it is a `Do` that sends its `CallKey`, [reset the run](../concepts/recovery.md#what-a-reset-does) from that call: it asks again under its old key, and you learn the answer. A resume does not ask, it returns the saved failure. A call that sends no key could do its work twice: do not reset, ask the provider. But a reset also makes the calls after it. If those must not happen, because they would send the goods, do not reset. Ask the provider, take care of it by hand, and name the call in `Skip`.

## Look first

Undo runs in your program, without a worker. So you pass the actions it may use:

<!-- snippet: examples/undo/main.go#actions -->
```go
charge, _ := undo.Undoable(Card{})
seat, _ := undo.Undoable(Seat{})
actions := []undo.Action{charge, seat}
```

The mail has none: nothing takes a letter back.

<!-- snippet: examples/undo/main.go#refused -->
```go
_, err = undo.Run(ctx, store, id, actions)
var open *undo.NotCoveredError
if errors.As(err, &open) {
	fmt.Fprintln(w, "nothing undone, not covered:", open.Keys)
}
```

<!-- snippet: examples/undo/output.txt#refused -->
```text
nothing undone, not covered: [mail#0]
```

The run did something that no action in the list can take back, so [`Run`](https://pkg.go.dev/github.com/ubgo/workflow/undo#Run) refuses the whole job and names it. It never does a part and calls that a success, but for the work of a `workflow.Run`: it has no undo, and is only [listed in `Passed`](#what-is-counted).

Bob decides that the mail does not matter. [`Skip`](https://pkg.go.dev/github.com/ubgo/workflow/undo#Skip) says so, by the name of the call. [`Plan`](https://pkg.go.dev/github.com/ubgo/workflow/undo#Plan) shows what would happen, and does nothing:

<!-- snippet: examples/undo/main.go#plan -->
```go
plan, err := undo.Plan(ctx, store, id, actions, undo.Skip("mail#0"))
if err != nil {
	return err
}
for _, e := range plan.Effects {
	fmt.Fprintln(w, "would undo", e.Key, "of", e.Action)
}
```

<!-- snippet: examples/undo/output.txt#plan -->
```text
would undo seat#0 of seat.book
would undo charge#0 of card.charge
```

The seat was booked last, so it goes first.

Without `Skip`, `Plan` returns the same refusal as `Run`, and beside it a plan with all it can tell: what would be undone, what was undone already, and in `NotCovered` what it cannot cover, with the reason. Show that on your page, also after the undo. With any other error, and when the refusal has no `Keys` since what a run above this one did is not kept any more, the plan is empty: that means that nobody can tell, and not that there is nothing to undo.

When a person looks at the plan and decides later, a colleague may reset the run in between, and the trip is booked after all. Pass `undo.Seen(plan.Mark)` to `Run`: it returns `journal.ErrPlanChanged` and undoes nothing when a run has changed since. A cancel of a run that had failed or changed does not count. So show the plan first, then cancel the run, then call `Run` with that mark.

## An error says "may still stand"

A run that was refused after it did other work ends its error with that work: `; may still stand: charge#0 (undo.Plan says what does)`. All that stood, or may have, when the run stopped is on that list: three things by name, the others as a number. The error, the [admin](../guides/operations.md) page and `journal.Standings` do not learn what an undo gave back, so a thing on the list may be back. So **ask `Plan` first, then pay or give back**:

1. **Let the topmost run stop**: this one, or the one its parents lead to. Until then it may give things back itself, and `Plan` returns `ErrNotStopped`.
2. **Call `Plan` for that run**, and find each thing in it. Read the plan also when it comes with a refusal, as above.

| It is in | So | Do this |
|---|---|---|
| `Effects`, not `Undone` | `Plan` knows of no end of a give-back. One may have begun | give it back with `Run`, **never by hand**: only `Run` asks again under the same key |
| `Effects`, with `Stuck` | `Run` stops there | what `Stuck` says |
| `Effects` and `Undone`, or `GivenBack` | it is back | nothing |
| `NotCovered` | nobody knows, or your list has no undo for it | what its `Why` says: mostly ask the provider, settle it by hand, and `Skip` it |
| `Passed` | a `workflow.Run` did it | look yourself |

To keep the charge and finish the work, [reset](../concepts/recovery.md#what-a-reset-does) this run: a new one would pay again. The reset is refused when an undo of it began. What you settle by hand, `Plan` does not learn of: write it down.

An error that is not `IsPermanent` and has no such list says nothing of what stands. What a `ReadOnly` or `NoEffect` action did is never on it.

## Do it

<!-- snippet: examples/undo/main.go#run -->
```go
done, err := undo.Run(ctx, store, id, actions, undo.Skip("mail#0"))
if err != nil {
	return err
}
fmt.Fprintln(w, "undone:", done.Undone)
```

The example does this twice:

<!-- snippet: examples/undo/output.txt#run -->
```text
airline: freed seat 12A
bank: gave back 120 EUR of receipt-7
undone: [seat#0 charge#0]
undone: [seat#0 charge#0]
```

The second round found both done, called nobody, and gave the same answer. Each undo is a run of its own, with the flow name `workflow.undo`. So if the program is killed in the middle, start it again: it goes on where it was.

The original run is still done and still shows the charge. It only keeps a mark, so nobody [starts it again](#pitfalls) by mistake.

For many runs, do not name each mail. Give the mail action an `Undo` that returns nil and put it in the list. That says once that a mail stays sent. A mail that nobody knows the end of is still refused, and `Skip` is for that one.

## What is counted

- **Every finished `Do`**, also those of child runs and those from before a reset.
- **Not what the flow gave back itself.** If the flow linked a refund to its charge with `Compensating`, and the refund is done, the charge is left alone. If a flow gave back several charges, each with a refund of its own, and one refund failed for good, `undo` makes just that one. The result lists all that was given back this way in `GivenBack`, each with the call that did it. The link means **all of it**, so do not use it for [a refund of a part](#a-refund-of-a-part).
- **Not a `workflow.Run`.** It is a plain function and has no undo. The result lists such calls in `Passed`. Read that list. Work that touches the outside belongs in an action, and this is one of the reasons.

## A refund of a part

A guest cancels a room late. The rule of the hotel: half of the 100 euros goes back. A day later Bob finds that the hotel had no water, and wants to give back the rest.

It is tempting to link the refund to the charge with `Compensating`. But the link says "the charge is given back". It does not know that it was a half. `undo` then leaves the charge alone, and the hotel keeps 50 euros. So make the refund an ordinary call:

<!-- snippet: examples/undo/part.go#part-flow -->
```go
stay := workflow.Define("hotel.stay", func(ctx workflow.Ctx, euros int) (string, error) {
	receipt, err := workflow.Do(ctx, "charge", Room{b}, euros)
	if err != nil {
		return "", err
	}
	// ... the guest cancels late, and gets half of it back
	half := Part{Receipt: receipt, Euros: euros / 2}
	if linked { // wrong: this says that all of it is back
		charge, _ := workflow.LastCall(ctx)
		return workflow.Do(workflow.Compensating(ctx, charge), "refund", PartRefund{b}, half)
	}
	return workflow.Do(ctx, "refund", PartRefund{b}, half) // right: an ordinary call
})
```

Two `Undo` methods do the rest. The one of the charge gives back **what is left**, so your bank, or your own table, must be able to tell it. The one of the refund does nothing. When nothing is left, `Undo` returns nil and asks for nothing: a try before this one may have given it back, and its answer was lost. If your provider can refund "the rest" without a sum, ask for that. Then each try sends the same request under the same key.

<!-- snippet: examples/undo/part.go#part-actions -->
```go
// Room charges a card for a room.
type Room struct{ bank bank }

// Undo gives back what is left of the charge, and not what was charged.
func (r Room) Undo(ctx context.Context, _ int, receipt string) error {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return errNoKey
	}
	left := r.bank[receipt]
	if left == 0 { // also when a try before this one gave it back, and its answer was lost
		return nil
	}
	return r.bank.giveBack(key, receipt, left)
}

// Part is a refund of a part of a charge.
type Part struct {
	Receipt string `json:"receipt"`
	Euros   int    `json:"euros"`
}

// PartRefund gives a part back.
type PartRefund struct{ bank bank }

// Undo does nothing: the customer keeps this part, and Room gives back the rest.
func (PartRefund) Undo(context.Context, Part, string) error { return nil }
```

<!-- snippet: examples/undo/part.go#part-run -->
```go
done, err := undo.Run(ctx, store, id, []undo.Action{room, refund})
if err != nil {
	return err
}
fmt.Fprintln(w, "undone:", done.Undone)
for _, g := range done.GivenBack {
	fmt.Fprintln(w, "the flow gave back", g.Key, "itself, by", g.By)
}
```

Look at the last number of the bank:

<!-- snippet: examples/undo/output.txt#part -->
```text
-- the refund is linked: true
bank: took 100 EUR
bank: gave back 50 EUR of receipt-8, the hotel has 50
undone: []
the flow gave back charge#0 itself, by refund#0
-- the refund is linked: false
bank: took 100 EUR
bank: gave back 50 EUR of receipt-8, the hotel has 50
bank: gave back 50 EUR of receipt-8, the hotel has 0
undone: [refund#0 charge#0]
```

`GivenBack` is how you notice such a link in a flow that is live already. Read it before you say that all the money is back.

A refund of the **whole** sum in several parts, 60 euros to the card and 40 by bank, is a true give-back. Make it in one action with the link. It returns an error until all of it is back.

## When it refuses

| It says | Because | Do this |
|---|---|---|
| not covered | a call has no undo in your list | pass the action, or `Skip` the call after you took care of it |
| not covered, `nobody knows whether it happened` | the call failed without a clear no, or its worker crashed | reset the run from there if the call sends a key, so that it asks again (a cancelled run takes no reset). Or ask the other side, then `Skip` it |
| not covered, `refund#0 may have given it back` | that call is a refund of this charge and nobody knows whether it worked, or it gave back the child's `Call` and nobody can say whether it was for this charge too. The text also names the child's own refund when that was refused. It stands beside `nobody knows whether it happened` when nobody knows the end of the charge either | look at the provider for this charge. Give it back by hand if it still stands, then `Skip` it |
| misuse, `Skip names …` | the run has no such name, or what it names did nothing: a card that was declined, a look | take the name from the list in the error, or from `Plan` |
| not covered, `~body` | the flow worked outside any saved call, as a plain job does | take care of it by hand, then `Skip("~body")`. After a reset, `Skip` each attempt that this error names. |
| not covered, `undo gave this one back already` | an earlier `Run` gave it back, and the run was changed after that | give back nothing for it, and `Skip` it |
| [`ErrNotStopped`](https://pkg.go.dev/github.com/ubgo/workflow/undo#ErrNotStopped) | the run is still working, or a child of it, or a run above it. Or one of them went on while it was undone | let them end, or cancel them and wait until they have stopped. Then call `Run` again. [What to do first](#before-you-undo) says which. A cancelled run stops before its children do, so a program asks again on this error |
| `ErrMisuse`, a child | its parent may have given back the same thing | undo the topmost run |

The run's own error may name fewer attempts than `undo` does: it leaves out one whose code ran again later. `undo` asks about each, because work outside a saved call has no key, so it may have been done each time.

A call in a child has a longer name, such as `pay#0/charge#0`: the parent's call first. A child of a `Spawn` has its item in between, and a run that used `ContinueAsNew` has the generation in front: `g3/month#0/<hash>#0/charge#0`. Take names from the refusal: a reset can change them.

**A child of a `Spawn` that fails while it gives back** may have no reset left. Once the parent knows that all children ended, neither the child nor the parent can start it again if it gave something back already, or may have. So give these calls a `Retry` with a long `Until`. If the child failed all the same, call `undo.Run` when all of them have stopped: on that child for its work alone, or on the parent, which also gives back what the parent did. It passes over what was given back. While nobody knows whether the failed one worked, `Run` undoes nothing and names it: ask the provider, give it back by hand if it still stands, and then `Skip` it.

## Many runs

For the 400 trips of the wrong import, list them with [`Query`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Query), and call `Plan` for each. Read them, then call `Run` for each, and write down which ones returned an error. Because a second round undoes nothing twice, you can repeat the whole list until it is clean. Take the names for `Skip` from each plan: one that settles nothing there is an error.

A second round needs the undo runs of the first: they are all that says what was given back. [`Retention`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Retention) keeps each as long as the run it belongs to. Of a run that lives on with `ContinueAsNew`, the retention deletes an old generation with its children and their undos: `undo` then refuses it by its name, such as `g1`, and cannot tell whether something was given back, so look at the provider before you pay. An undo run that somebody cancelled counts as undone when it had given the money back before that. If it had not, `Run` stops there each time, and `Plan` says so in `Stuck`: look at the provider, give back what still stands, and `Skip` it. Never delete an undo run by hand while its run is there: `undo` would give the money back again, and the provider would see a new key. `Plan` says of each effect whether it is `Undone`.

## Pitfalls

- **A give-back without the link.** A refund that the flow made without `Compensating` is a call like any other for `undo`, so it refuses and names it. If the flow gives back a part as a rule, write the two `Undo` methods of [a refund of a part](#a-refund-of-a-part): that settles every run. If it is about one run, or your charge can only be given back in full, name both in `Skip`, the refund and its charge, and pay what is missing by hand. With the refund alone, `undo` pays the money back a second time. A refund made in a `workflow.Run` is worse: `undo` passes over it and pays again without a question. For the work of children started with `Spawn` there is no link, so this is always yours to do.
- **Skipping to make the error go away.** `Skip` means "I took care of it". `undo` does not look at a charge you skip, so it stays charged if nobody gave it back. `Skipped` in plan and result shows your names, not what stands. After a reset `pay#0` is the newest payment and `a1/pay#0` that of attempt 1.
- **Going on after you gave money back by hand.** `Skip` does not mark the call, because `undo` cannot know whether you gave the money back or kept it. When you skipped everything, no mark is left on the run at all, and a resume goes on and sends the goods for money that is back. So do not resume that run, and do not reset it under the old key. Start a new one, or reset it with the call in `NextKey` (a cancelled run takes no reset).
- **Undo, then reset or resume.** A refunded charge still counts as done in the history. A reset from a later call would ship the goods for money that is no longer there. So `undo.Run` marks the run before it gives anything back, and every run above it. From then on a resume is refused, and so is a reset that keeps such a call or asks with its old key. The error is a [`*journal.ForwardError`](https://pkg.go.dev/github.com/ubgo/workflow/journal#ForwardError) and says how to go on: start a new run, or reset from the charge with `NextKey`, which charges anew. A cancel is always allowed, and starts nothing that was undone: when you cancel a child that stopped as changed, the runs above it go on only if no undo touched them. Else they stay as they are, and their page says what to do. Use `NextKey` only after the undo has ended well. A cancel frees the run's key, unless it was started with [`KeepKey`](https://pkg.go.dev/github.com/ubgo/workflow#KeepKey). Then a repeated webhook charges again, so stop that first.
- **Another codec.** On a store with encrypted payloads, `undo` must be able to read them, or it refuses. Pass [`journal.WithCodec`](https://pkg.go.dev/github.com/ubgo/workflow/journal#WithCodec)`(store, c)`, with the `c` of your [`engine.Codec`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Codec).
- **A key that is not there now.** The key service is down, or this host does not have the key. Then `Run` and `Plan` return [`ErrNotOpened`](https://pkg.go.dev/github.com/ubgo/workflow/undo#ErrNotOpened), and nothing was undone. Try again later, or on a host that has the key. Do not give the money back by hand, or the next `Run` pays it a second time. Only if the key is lost for good, do it by hand and `Skip` those calls.
- **An undo that floods the provider.** Its calls take no place of a [limit](../concepts/schedules-and-limits.md). To count them, call `undo.Run` in an action of a flow that has the limit. The [package page](https://pkg.go.dev/github.com/ubgo/workflow/undo#hdr-Encrypted_payloads_and_limits) has such an action.

## Next

- [Recovering a failed run](../concepts/recovery.md): when the run should go on, not go back.
- [Writing an action for a payment provider](../guides/payment-provider.md#the-refund): a refund that cannot be paid twice.
