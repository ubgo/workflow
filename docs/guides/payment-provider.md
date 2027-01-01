# Writing an action for a payment provider

Alice orders a lamp for 40.00. Your program asks the payment provider to charge her card. The provider takes the money, and then the connection breaks. Your program never hears the answer. If it gives up, Alice paid for nothing. If it asks again carelessly, she pays twice.

This page writes two actions, a charge and a refund, that get this right. You should know [what an action is](../concepts/flows-and-calls.md#write-an-action) and [how a call retries](../concepts/errors-and-retries.md).

## The provider

The example has a small fake provider in [provider.go](../../examples/payment-provider/provider.go). It behaves like a real one, also where that hurts:

- It takes an **idempotency key**: your own name for one request. The first request with a key does the work. A later one with the same key gets the saved answer.
- It saves every answer to work it began, **server errors included**, and forgets it after 24 hours. Stripe's API v1 behaves this way.
- It refuses a key that comes back with another body.
- It can do the work and lose the reply, decline a card, or say that you ask too often.
- It lists the charges of an order when you give it your own order id.

Read your provider's documentation for each of these points before you copy the code.

## The charge

Start with the input:

<!-- snippet: examples/payment-provider/actions.go#charge-input -->
```go
// ChargeInput is one payment: what makes this request this request.
type ChargeInput struct {
	Order string `json:"order"`
	Card  string `json:"card"` // the provider's token for a card, never its number
	Cents int64  `json:"cents"`
}
```

The input is saved with the call, and the key is made from it. So it holds only **what makes this request this request**:

- **Your own type, never the provider's.** If you save the parameter struct of a vendor's library, an update of that library can add a field. The saved input is then different, and every payment that waits [stops as changed](../concepts/versions.md#a-changed-run).
- **No time and no random number.** With a new value the same payment gets a new key, and Alice pays again.
- **No text from today's config.** After a deploy the input differs, and a changed input is a new key and a second payment. What may change belongs in the flow's input, which is saved once, when the run starts, and copied from there.
- **No secret.** The provider's token for a card is fine if it is useless without your API key. A card number is not. See [Secrets](../concepts/secrets.md).

Now the action:

<!-- snippet: examples/payment-provider/actions.go#charge -->
```go
type Charge struct {
	p         *provider
	statement string // from your config: what Alice reads on her card statement
}

func (Charge) Name() string { return "payments.charge" }
func (Charge) Keyed() bool  { return true }

func (c Charge) Run(ctx context.Context, in ChargeInput) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	id, err := c.p.createCharge(key, chargeParams{
		Order: in.Order, Reference: key, Card: in.Card, Cents: in.Cents, Statement: c.statement,
	})
	if err != nil {
		return settle(err, func() (string, bool, error) { return c.find(in.Order, key) })
	}
	return id, nil
}

// find looks for the charge that this very request made.
func (c Charge) find(order, key string) (string, bool, error) {
	charges, err := c.p.chargesOf(order)
	for _, ch := range charges {
		if ch.Reference != key {
			continue // another request's
		}
		switch ch.Status {
		case "paid", "pending":
			return ch.ID, true, nil // what the lost reply would have said
		case "declined":
		default: // refunded, bounced, or new to us
			return "", false, fmt.Errorf("%s is %s: a person must look", ch.ID, ch.Status)
		}
	}
	return "", false, err
}
```

- **The name never changes.** Saved runs refer to `payments.charge`. You may rename the Go type, not this text.
- **[CallKey](https://pkg.go.dev/github.com/ubgo/workflow#CallKey) goes out as the idempotency key.** It is the same on every try, in every process, and after a [reset](../concepts/recovery.md#which-key-a-call-sends) with the same input.
- **`Keyed` tells others that you send it.** The library cannot check this promise. The test below does.
- **The key is also sent as `Reference`**, a text the provider stores beside the charge. Many call this metadata. It lets `find` recognise the charge days later.

A whole key looks like this: `i_d4eaf4a31818d8601d3759275f73fb55/charge~h8e6ed48f1e944b67#0`. That is about 60 characters, and more with a longer call id. The first half is the run's, and is the same for all its calls. **Never cut a key.** If the provider's field is shorter, send a hash of the whole key, and let `find` compare with that hash.

`find` asks for the charges of the order and takes the one with our key. Do not take any other charge of the order: it may be one you gave back last week. Then it reads the status, and only a declined charge counts as "not there":

- **A pending one was accepted.** A bank debit can take days. Ask again under a new key, and there are two debits. The action returns the id, as it does when the first reply arrives. That id does not say that the money came: see [Payments that settle later](#payments-that-settle-later).
- **A status you do not know is an error, unmarked.** Here that is also a refunded charge, or a debit that was accepted and then bounced: the flow must not go on as if Alice had paid. Do not count a bounced one as declined, because its key still brings back the saved success.

A real client also takes `ctx`: pass it on, so that a [Timeout](https://pkg.go.dev/github.com/ubgo/workflow#Timeout) stops the request.

## Which error is which

Every failure is one of three things: *a clear no*, *later*, or *nobody knows*. The dangerous mistake is to call the third one a no.

| The provider's answer | What it means | What the action returns |
|---|---|---|
| Timeout, broken connection, no reply | nobody knows | the error, unmarked |
| 429, too many requests | later | [RetryAfter](https://pkg.go.dev/github.com/ubgo/workflow#RetryAfter) with the provider's delay |
| The card is declined, the request is invalid | a clear no | [Permanent](https://pkg.go.dev/github.com/ubgo/workflow#Permanent) |
| 5xx | nobody knows | look: return the charge if it is there, else the error, unmarked |
| A **saved** 5xx, sent again | the request is over, and no new try happened | look: return the charge if it is there, else `Permanent` |
| The key was used with another body | an earlier request had this key, and nobody knows what became of it | look: return the charge if it is there, else the error, unmarked |
| Anything else | you do not know | the error, unmarked |

The same table as code. Both actions use it. It looks before every no, since a repeat may be refused although the first request did the work:

<!-- snippet: examples/payment-provider/actions.go#settle -->
```go
// settle says what an error of the provider means. look asks the provider
// whether the work was done all the same.
func settle(err error, look func() (id string, found bool, err error)) (string, error) {
	var api *apiError
	if !errors.As(err, &api) {
		return "", err // no answer came: nobody knows
	}
	if api.Status == 429 {
		return "", workflow.RetryAfter(api.RetryAfter, err)
	}
	id, found, lookErr := look()
	switch {
	case lookErr == nil && found:
		return id, nil // it was done
	case lookErr != nil:
		return "", errors.Join(err, lookErr) // could not look, or not understood
	case api.Code == codeAlreadyRefunded, api.Code == codeKeyReused:
		return "", err // an earlier request may still be at work
	case api.Replayed, api.Status == 400, api.Status == 402:
		return "", workflow.Permanent(err) // a clear no: this request is over, and did nothing
	}
	return "", err // not understood: nobody knows
}
```

Three rows need a closer look.

**A saved 5xx is not a fresh try.** The provider broke at the first request and saved the 500 under the key. Each retry gets that same 500 back. So the action looks for itself. Here no money was taken:

<!-- snippet: examples/payment-provider/output.txt#stored -->
```text
the provider breaks before the work
  provider: charge, key charge~h8e6e#0: 500 internal_error
  provider: charge, key charge~h8e6e#0: 500 internal_error (a saved answer)
  => charge#0: 500 internal_error (a saved answer)
reset from the charge
  provider: charge, key charge~h8e6e#0~d1: ch_1
  => ch_1
paid 1 time(s), given back 0 time(s)
```

The second try got the saved answer, found no charge, and said `Permanent`. That is why the reset sent a [new key](../concepts/recovery.md#which-key-a-call-sends), with `~d1` at its end, and the provider really tried again.

You may say `Permanent` here only because two things are true: the request is over, and a charge shows up in the provider's list at once. `Replayed` tells the first; some providers send it as a header. If yours does not, or its list lags behind, return the error unmarked and let a person look. If there is no charge, a reset after the provider forgot the key is a fresh try.

**A key with another body** happens when an action adds something that is not in its input. `statement` is such a thing: a deploy changes the text between two tries. The refusal is about the second request. The first one may have taken the money, or may still be at work, so this is never a clear no, although the provider says 400. If the charge is not there, go back to the old text and reset: the key then brings back its own answer. To avoid it, take the text from the flow's input, and save it with the order: a run accepts only the input it started with, so after the deploy it must be continued with the old text. Do not copy it from the config into the action's input: then the deploy does not lead to this refusal, but to a new key and a second payment.

**The last row is the default.** Unmarked is the safe choice: at worst, you get an old answer again. A wrong `Permanent` leads to a new key, and to a second payment.

## Prove it

First without a retry. The reply is lost, the run fails, and a person resets it from the charge:

<!-- snippet: examples/payment-provider/output.txt#lost -->
```text
the reply is lost
  provider: charge, key charge~h8e6e#0: the connection broke before the answer came
  => charge#0: the connection broke before the answer came
reset from the charge
  provider: charge, key charge~h8e6e#0: ch_1
  => ch_1
paid 1 time(s), given back 0 time(s)
```

Both requests had the same key, so the second one brought back the first charge.

To do without the person, give the call a [RetryPolicy](https://pkg.go.dev/github.com/ubgo/workflow#RetryPolicy):

<!-- snippet: examples/payment-provider/main.go#policy -->
```go
var policy = workflow.RetryPolicy{Attempts: 6, Initial: 2 * time.Second, Max: time.Minute, Until: time.Hour}
```

Keep `Until` far below the time the provider remembers a key. Then no try starts after that, also when the program was stopped meanwhile. A reset by a person still can, as [After the provider forgot](#after-the-provider-forgot) shows. A rate limit needs the policy too: `RetryAfter` counts as a try.

This is the test every payment action should have. `Pay` is a flow with one call, the charge, and `open` and `run` set up the fake provider and a clock that jumps:

<!-- snippet: examples/payment-provider/main_test.go#once -->
```go
// paidOnce loses the first reply, lets the action try again, and counts.
func paidOnce(t *testing.T, action func(*provider) chargeAction) error {
	d := open(t.Context(), io.Discard, t.TempDir())
	d.p.faults = []fault{loseReply}
	id, err := d.run("", Pay(action(d.p), workflow.Retry(policy)))
	if err != nil {
		return err
	}
	if n := d.p.taken(); n != 1 || id != "ch_1" {
		return fmt.Errorf("alice paid %d times, and the flow knows only %s", n, id)
	}
	return nil
}

func TestALostReplyIsPaidOnce(t *testing.T) {
	if err := paidOnce(t, func(p *provider) chargeAction { return Charge{p: p} }); err != nil {
		t.Fatal(err)
	}
}
```

Does the test really notice a missing key? Try it once with an action that is wrong on purpose:

<!-- snippet: examples/payment-provider/main_test.go#nokey -->
```go
// noKey is Charge with one mistake: it does not send the key.
type noKey struct{ Charge }

func (c noKey) Run(ctx context.Context, in ChargeInput) (string, error) {
	return c.p.createCharge("", chargeParams{Order: in.Order, Card: in.Card, Cents: in.Cents})
}

func TestTheTestFindsAMissingKey(t *testing.T) {
	err := paidOnce(t, func(p *provider) chargeAction { return noKey{Charge{p: p}} })
	if err == nil || err.Error() != "alice paid 2 times, and the flow knows only ch_2" {
		t.Fatal("a charge without a key passed:", err)
	}
}
```

Alice paid twice, and the flow knows about one payment only. For your own action, let its client talk to a small `httptest` server that saves answers by key and drops the first reply.

The rest of the table is tested in [main_test.go](../../examples/payment-provider/main_test.go).

## After the provider forgot

The key protects Alice for 24 hours. Suppose the reply is lost on Friday, and somebody resets the run on Monday:

<!-- snippet: examples/payment-provider/output.txt#late -->
```text
friday, the reply is lost
  provider: charge, key charge~h8e6e#0: the connection broke before the answer came
  => charge#0: the connection broke before the answer came
monday, reset from the charge
  provider: charge, key charge~h8e6e#0: ch_2
  => ch_2
paid 2 time(s), given back 0 time(s)
```

The key was the same, but the provider no longer knew it. The library does not know how long your provider remembers, so it cannot warn you.

**It also happens without a reset.** Suppose the program stops on Friday, during the charge or between two tries. On Monday it is started again, and the run goes on where it was: it asks again by itself, before anybody can look. `Until` in the retry policy prevents this: the late try does not start, the call fails, and a person decides. A policy without `Until`, or no policy at all, does not.

So a payment action should look before it asks:

<!-- snippet: examples/payment-provider/actions.go#late -->
```go
// LateCharge is a Charge that is safe days later too: it looks before it asks.
type LateCharge struct{ Charge }

func (c LateCharge) Run(ctx context.Context, in ChargeInput) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	id, found, err := c.find(in.Order, key)
	if err != nil || found {
		return id, err
	}
	return c.Charge.Run(ctx, in)
}
```

<!-- snippet: examples/payment-provider/output.txt#late-safe -->
```text
friday, the reply is lost
  provider: charge, key charge~h8e6e#0: the connection broke before the answer came
  => charge#0: the connection broke before the answer came
monday, reset from the charge
  => ch_1
paid 1 time(s), given back 0 time(s)
```

On Monday nothing was charged: the action found Friday's charge by its reference. This costs one more request per try. It does not replace the key, because two requests at the same moment would both find nothing. You may add these lines to an action in use, since its name and input stay, but only if it already sent the key as `Reference`. Older charges have no reference to find.

With an action that does not look, a person must do it. Before every reset of a payment, **search the provider for the order id**. If there is no charge, reset. If there is one, a reset from the charge after the 24 hours takes the money again. If somebody already gave that charge back by hand, do not start this run again. Start a new one with a new id if Alice still wants the lamp.

## The refund

The lamp is paid, but no courier has a driver. The money must go back. A refund is a second action, with its own name and its own input, which **names the charge**:

<!-- snippet: examples/payment-provider/actions.go#refund -->
```go
// RefundInput names the charge to give back, all of it.
type RefundInput struct {
	Order  string `json:"order"`
	Charge string `json:"charge"`
	Cents  int64  `json:"cents"` // what was paid
}

type Refund struct{ p *provider }

func (Refund) Name() string { return "payments.refund" }
func (Refund) Keyed() bool  { return true }

func (r Refund) Run(ctx context.Context, in RefundInput) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.refund: called outside a flow, so there is no key")
	}
	id, err := r.p.createRefund(key, refundParams{Charge: in.Charge})
	if err != nil {
		return settle(err, func() (string, bool, error) { return r.find(in) })
	}
	return id, nil
}

// find reports whether all of the money is back, whoever sent it.
func (r Refund) find(in RefundInput) (id string, all bool, err error) {
	refunds, err := r.p.refundsOf(in.Charge)
	var back int64
	for _, re := range refunds {
		id, back = re.ID, back+re.Cents
	}
	return id, back >= in.Cents, err
}
```

`refundsOf` lists the refunds of a charge. This action gives back the whole charge, so it is done when all of the money is back, also when a colleague sent it by hand. A part is not enough: if a colleague gave back 10.00 and the provider then refuses the refund, the call fails, and you still owe the rest. So `already_refunded` is good news: `settle` looks, finds the refund, and the call is done.

In the flow, link the two calls:

<!-- snippet: examples/payment-provider/main.go#flow -->
```go
// Sell takes the money and books the courier, or gives the money back.
func Sell(p *provider, courier *Courier) workflow.Flow[Order, string] {
	return workflow.Define("order.sell", func(ctx workflow.Ctx, o Order) (string, error) {
		id, err := workflow.Do(ctx, "charge", LateCharge{Charge{p: p}},
			ChargeInput{Order: o.ID, Card: o.Card, Cents: o.Cents}, workflow.Retry(policy))
		if err != nil {
			return "", err
		}
		paid, _ := workflow.LastCall(ctx)

		label, err := workflow.Do(ctx, "courier", courier, o.ID)
		if err != nil && !workflow.IsPermanent(err) {
			return "", err // nobody knows: the parcel may be on its way
		}
		if err != nil {
			_, undo := workflow.Do(workflow.Compensating(ctx, paid), "refund", Refund{p},
				RefundInput{Order: o.ID, Charge: id, Cents: o.Cents}, workflow.Retry(policy))
			return "", errors.Join(err, undo)
		}
		return label, nil
	})
}
```

**Give the money back only after a clear no.** The three answers of the table hold for the courier too. If its reply was lost, the parcel may be on its way, and a refund would make it a present. So the flow returns the error, and a reset from `courier#0` asks again under the same key. This works only if the courier's action marks its clear no with `Permanent`, as every action should.

[LastCall](https://pkg.go.dev/github.com/ubgo/workflow#LastCall) stands directly after the charge and names it. [Compensating](https://pkg.go.dev/github.com/ubgo/workflow#Compensating) saves with the refund which charge it gives back. A later reset reads this link and is refused, so no lamp goes out whose money went back. If Alice still wants it, start a new run with a new id. Link money that goes back at a good end in the same way, such as a deposit. [Recovery](../concepts/recovery.md#after-a-refund-a-run-only-goes-forward) shows that.

The refund has its own key, so a lost reply is as harmless as before:

<!-- snippet: examples/payment-provider/output.txt#refund -->
```text
no courier, and the reply to the refund is lost
  provider: charge, key charge~h8e6e#0: ch_1
  provider: refund, key refund~h1a83#0: the connection broke before the answer came
  provider: refund, key refund~h1a83#0: re_1
  => courier#0: no driver today
paid 1 time(s), given back 1 time(s)
```

If the refund fails as well, `errors.Join` puts both errors in the message, so somebody can act.

### Nobody knows

Here the provider gave no reply to any of the six tries:

<!-- snippet: examples/payment-provider/output.txt#refund-unknown -->
```text
  => courier#0: no driver today, and refund#0: the connection broke before the answer came
reset from the refund
  provider: refund, key refund~h1a83#0: re_1
  => courier#0: no driver today
paid 1 time(s), given back 1 time(s)
```

Alice may have her money or not. Reset the run **from the refund**. It is asked again under its own key, and now there is an answer. This action is safe after the 24 hours too, but only because it gives back everything: the provider refuses to give back a whole charge twice, and the action then finds the refund that exists.

The run still ends with the courier's error, because the lamp was not delivered. But the refund is now certain. Until it is, start no new run for this order: if the money did not go back, Alice would pay twice. The run itself takes no reset from the charge or from the courier, before or after.

### Refused

<!-- snippet: examples/payment-provider/output.txt#refund-refused -->
```text
the provider refuses the refund
  provider: charge, key charge~h8e6e#0: ch_1
  provider: refund, key refund~h1a83#0: 400 refund_refused
  => courier#0: no driver today, and refund#0: 400 refund_refused; may still stand: charge#0 (undo.Plan says what does)
reset from the refund
  provider: refund, key refund~h1a83#0~d1: re_1
  => courier#0: no driver today
paid 1 time(s), given back 1 time(s)
```

The provider said no, so **nothing went back, and you owe Alice 40.00**. Asking again changes nothing until a person has removed the cause, such as an empty balance with the provider. Then reset from the refund: after a clear no it goes out under a new key, as a new request.

If the cause cannot be removed, pay Alice another way, and leave this run as it is. The run does not know about your bank transfer, and a reset could send her a lamp that nobody paid for. Nor does `undo.Plan`, so write it down.

For any other run whose error says `may still stand`, [ask `undo.Plan` first](../libraries/undo.md#an-error-says-may-still-stand) before you pay.

## Payments that settle later

The flow above is for a payment that is certain when the call returns, such as a card. A bank debit is only accepted then, and it can bounce days later. Such a flow [waits](../concepts/waiting.md) for the provider's word before the goods go out, and that adds three rules:

- **The signal carries the charge's id, and the flow compares it** with the id this charge returned. If it names another charge, wait again. After a reset, the word about the old debit is still there. Without the comparison, the goods go out for a debit that has not arrived.
- **After the word, ask the provider for the charge once more**, in a call of its own, before the goods go out. Somebody may have given the money back while the run waited.
- **A time limit is not a no.** When [ErrTimeout](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables) comes, the debit may still arrive. Return the error, and let a person look. After a bounce, start a new run with a new id.

This page has no tested example of such a flow. Test yours with a debit that bounces, and with a reset after it.

## Before it goes live

1. The action's name is final.
2. The input is your own type, with no time, random number or secret in it.
3. Each item has its id in the input. Two order lines of 15.00 look the same without it.
4. The key goes out with every request, and again as a reference you can search for.
5. Only a clear no is `Permanent`. Everything you do not know is unmarked.
6. Before it says no, the action looks whether the work was done.
7. It also looks before it asks, as `LateCharge` does, since somebody may reset the run days later.
8. The retry policy has an `Until`, far below the time the provider remembers a key.
9. The test with the lost reply passes, and fails without the key.
10. The refund names its charge, is linked with `Compensating`, has a retry, and follows only a clear no.
11. Somebody is told when a run fails, and knows this page.

## Pitfalls

- **Two equal lines.** Two calls with the same input both run, but only their order tells them apart. After a reset with one line less, a key can belong to the other line. Put the line's id in the input. [`workflowtest.Check`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#Check) fails a test over this.
- **A second run for the same order.** Its keys are new, and `LateCharge` finds nothing, because it looks for the new key. Use the order's id as the run's id, and reset the run you have. Start a second one only when the provider's page shows the first charge as given back.
- **Going on after an unknown charge.** When the charge fails and [IsPermanent](https://pkg.go.dev/github.com/ubgo/workflow#IsPermanent) says false, the money may be gone. Return the error, and reset the run later. Do not tell Alice that she was not charged.
- **A reset from an earlier call that decides the amount.** Say a call `rate#0` reads today's rate, and the charge after it is unknown. A reset from `rate#0` reads another rate, so the charge has another input, a new key, and Alice pays twice. `LateCharge` does not help, because it looks for the new key. Settle the charge first: reset from `charge#0`.
- **A refund of a part.** The provider may accept two of them. Put the amount and an id of your own in the input, send the key as a reference, and look for that before you ask, as `LateCharge` does. Looking only after an error is not enough here.
- **A refund that fails later.** Some providers accept a refund and report days later that it did not arrive. Listen to their webhook, and do not count such a refund when you look. The run believes that the money is back, and it does not make a refund again that is done. So send this money by hand, and start no new run for the order before Alice really has it: that would charge her again.

## Next

- [Recovering a failed run](../concepts/recovery.md): what a reset keeps, and which key a call sends.
- [Errors and retries](../concepts/errors-and-retries.md): how a flow recognises a declined card.
- [Testing flows](../start/testing.md): the fake clock, and the checks to run before a deploy.
