# Update: ask a running flow

Alice's cart is a run. It lives as long as she shops, and her browser sends it a message for each thing she puts in. Now the page should show the new total next to the button. A signal brings the message in, but it brings nothing back. The page wants an answer.

The package [`update`](https://pkg.go.dev/github.com/ubgo/workflow/update) is a signal with a reply. Your program asks, the flow answers, and the program gets the answer as a Go value.

## The flow answers

<!-- snippet: examples/update/main.go#flow -->
```go
// Item is what a customer puts into the cart.
type Item struct {
	Name  string `json:"name"`
	Cents int    `json:"cents"`
}

var (
	// Add is a question: put this in, and what is the total now?
	Add = workflow.NewSignal[update.Request[Item]]("add")
	Pay = workflow.NewSignal[string]("pay")
)

var Cart = workflow.Define("cart", func(ctx workflow.Ctx, customer string) (int, error) {
	total, paid := 0, false
	for !paid {
		_, err := workflow.Select(ctx, "next",
			workflow.On(Add, func(ctx workflow.Ctx, r update.Request[Item]) (int, error) {
				sum, err := update.Reply(ctx, r, func(_ context.Context, it Item) (int, error) {
					if it.Cents <= 0 {
						return 0, errors.New(it.Name + " has no price")
					}
					return total + it.Cents, nil
				})
				if err == nil {
					total = sum
				}
				return total, nil // a refused item does not end the cart
			}),
			workflow.On(Pay, func(workflow.Ctx, string) (int, error) { paid = true; return total, nil }),
		)
		if err != nil {
			return 0, err
		}
	}
	return total, nil
}, workflow.Accepts(Add, Pay))
```

Two things are different from a plain signal.

- **The signal carries an [`Request`](https://pkg.go.dev/github.com/ubgo/workflow/update#Request)** around your type. It has the id that ties the answer to the question.
- **The flow answers with [`Reply`](https://pkg.go.dev/github.com/ubgo/workflow/update#Reply).** It runs your function once and saves what it returns. That saved result is the answer.

After it, `Reply` returns the same answer to the flow, on every pass. Here the flow takes the new total from there. Do not change `total` inside the function: it does not run again on the next pass, and the change would be lost.

When the function returns an error, the one who asked gets it. This flow then goes on. An item without a price is not a reason to close the cart.

## The program asks

<!-- snippet: examples/update/main.go#ask -->
```go
ask := func(it Item) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	total, err := update.Ask[Item, int](ctx, history.Of(eng), cart.Ref(), Add, it)
	switch {
	case errors.Is(err, update.ErrReplyFailed):
		fmt.Fprintln(w, it.Name, "was refused")
	case errors.Is(err, update.ErrNoReply):
		fmt.Fprintln(w, "the cart gave no answer: look at it first")
	case err != nil:
		fmt.Fprintln(w, "no answer yet:", err) // it may still be added
	default:
		fmt.Fprintf(w, "%s is in, the total is %d.%02d\n", it.Name, total/100, total%100)
	}
}
```

<!-- snippet: examples/update/output.txt#ask -->
```text
lamp is in, the total is 40.00
chair is in, the total is 65.50
gift was refused
paid 65.50
the cart gave no answer: look at it first
```

[`Ask`](https://pkg.go.dev/github.com/ubgo/workflow/update#Ask) sends the question and waits for the answer. It reads the answer in the history of the run, so it takes the engine as [`history.Of(eng)`](https://pkg.go.dev/github.com/ubgo/workflow/engine/history#Of). A worker has to take the run, so it takes a moment. `Ask` looks for the answer every 10 milliseconds. [`Poll`](https://pkg.go.dev/github.com/ubgo/workflow/update#Poll) changes that. Take a longer time when many people ask at once, since each look is a read of the database.

Four things can come back:

| Result | It means | Do |
|---|---|---|
| a value | the flow answered | show it |
| [`ErrReplyFailed`](https://pkg.go.dev/github.com/ubgo/workflow/update#ErrReplyFailed) | the flow's function returned an error | show it. The error holds its text |
| [`ErrNoReply`](https://pkg.go.dev/github.com/ubgo/workflow/update#ErrNoReply) | the run stopped or moved on and did not answer: it is done, cancelled, failed or changed, or a reset took the answer back | look at the run before you ask again. If it is done or cancelled, the cart is closed: start another one. If not, it may still act on the first question |
| the error of your ctx | no answer in time | nobody knows yet, see below |

## No answer in time

A deadline ends the asking, not the question. The signal is saved. If all workers are down for a minute, the lamp goes into the cart when they are back, and Alice's page has given up long before.

So do not ask again without thought. A second `Ask` is a second question, and Alice gets two lamps. Better:

- read what the run says, and show that,
- or put an id of your own into the question, and let the flow remember what it answered. It gives the first answer again.

The second way is the one for a web page. A click that comes twice, or a browser that sends a form again, makes your handler call `Ask` twice. So the page makes the id, once for each click it means, and not the handler. [This example](https://pkg.go.dev/github.com/ubgo/workflow/update#example-Reply-SentTwice) has the flow for it. It goes on with [`ContinueAsNew`](../concepts/waiting.md#runs-that-live-for-months) too, and takes the newest answers along in its input: without them, a click that comes again in the next generation would add a second lamp.

Always give `Ask` a deadline. A flow that takes the signal and never calls `Reply` makes it wait for ever.

Inside an action, `Ask` makes the id from the call. When the action is tried again, it asks the same question, and gets the same answer.

## While slow work goes on

A gym takes the fee of the month, and the bank is down for an hour. Meanwhile Bob changes his plan and wants to see it. A flow takes a question only at a `Wait` or a `Select`. If the charge were a `Do` of the flow, tried again and again, Bob's page would wait for the bank.

So the charge is a run of its own, started with [`Spawn`](../concepts/children.md#many-children-spawn), and the flow waits for both at once:

<!-- snippet: examples/update/busy.go#busy -->
```go
// refundFee gives a charge back. Its key is made from the charge.
type refundFee struct{ *bank }

func (refundFee) Name() string { return "gym.refund" }
func (refundFee) Keyed() bool  { return true } // a repeat is safe: the bank knows the key below

func (a refundFee) Run(_ context.Context, charge string) (string, error) {
	return a.request("refund-"+charge, "gave "+charge+" back", "re_1")
}

var (
	Change = workflow.NewSignal[update.Request[string]]("change-plan")
	Leave  = workflow.NewSignal[string]("leave")
)

func gym(b *bank) (member, month workflow.Flow[Month, string]) {
	patient := workflow.RetryPolicy{Until: 24 * time.Hour, Initial: 20 * time.Millisecond, Max: time.Minute}
	month = workflow.Define("gym.month", func(ctx workflow.Ctx, m Month) (string, error) {
		return workflow.Do(ctx, "charge", chargeFee{b}, m)
	}, workflow.Retry(patient))

	member = workflow.Define("gym.member", func(ctx workflow.Ctx, m Month) (string, error) {
		fee, err := workflow.Spawn(ctx, "month", month, []Month{m})
		if err != nil {
			return "", err
		}
		plan, charge := "basic", ""
		for charge == "" {
			_, err := workflow.Select(ctx, "next",
				workflow.On(Change, func(ctx workflow.Ctx, r update.Request[string]) (string, error) {
					was := plan
					plan = r.Body
					return update.Reply(ctx, r, func(_ context.Context, to string) (string, error) {
						return was + " is now " + to, nil
					})
				}),
				workflow.On(fee.Done(), func(_ workflow.Ctx, g workflow.GroupResult[string]) (string, error) {
					one := g.Children[0]
					if one.Status != workflow.StatusDone {
						return "", fmt.Errorf("the charge failed, and it may have been made: %s", one.Err)
					}
					charge = one.Out
					return charge, nil
				}),
			)
			if err != nil {
				return "", err
			}
		}
		if _, err := workflow.Wait(ctx, "leave", Leave); err != nil {
			return "", err
		}
		_, err = workflow.Do(ctx, "refund", refundFee{b}, charge, workflow.Retry(patient))
		return "left with the plan " + plan, err
	}, workflow.Accepts(Change, Leave))
	return member, month
}
```

<!-- snippet: examples/update/output.txt#busy -->
```text
bank: closed
page: basic is now gold
bank: took 30 EUR from bob for May
bank: gave ch_1 back
bob left with the plan gold
bank: did that already: gave ch_1 back
```

[`Compensating`](https://pkg.go.dev/github.com/ubgo/workflow#Compensating) cannot link a refund to the work of a `Spawn`. So the refund here does not send its `CallKey`. Its key is made from the id of the charge. Whoever gives this charge back, the flow or [`undo`](undo.md) later, has to send the bank this same key. Then the bank pays once, as long as it remembers the key. So the `Undo` of the charge must build the key from the id too, and not take its `CallKey`.

If the charge fails for good, the flow returns the child's error. To try again, [reset it from the `Spawn`](../concepts/recovery.md#what-a-reset-does).

## When a plain signal is enough

Use [`Send`](https://pkg.go.dev/github.com/ubgo/workflow#Send) when nobody waits for the answer. It needs one write and no reading.

If you only want to know how the cart is doing, do not ask at all. The flow can call [`Progress`](https://pkg.go.dev/github.com/ubgo/workflow#Progress), and your program reads the run. It sees the last value from before the run began to wait. That works also when no worker is there.

Each question makes two saved calls in the history. A cart that is asked thousands of times should go on in a fresh history now and then, see [Runs that live for months](../concepts/waiting.md#runs-that-live-for-months).

## Pitfalls

- **The signal is not in `Accepts`.** Then the send is refused, as with any signal.
- **Encrypted payloads.** `Ask` opens the answer with the codec of the engine you give to `history.Of`. So the program that asks needs the same [`engine.Codec`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Codec) and the same keys as the workers. Without them `Ask` sends nothing, and its error says so. A program that must not have the keys can use a plain signal.
- **Work with an effect in the reply.** The function of `Reply` may run twice when a worker dies in it, like any `workflow.Run`. Charge a card in a `Do` before you reply.

## Next

- [Waiting](../concepts/waiting.md#the-first-of-several-things): `Select` and signals.
- [The engine](../layers/engine.md): reading and listing runs.
