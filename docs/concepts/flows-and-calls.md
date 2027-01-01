# Flows and calls

Alice orders a lamp for 40.00. Your program charges her card, and then the server restarts before it books the courier. Alice should see one charge and one parcel. She does, because the charge was saved when it finished: the next process goes on after it.

A **flow** is a Go function with a name. A **call** is a step inside it whose result is saved. This page explains both.

## A job is a flow with no calls

The smallest flow is a plain background job. [Define](https://pkg.go.dev/github.com/ubgo/workflow#Define) binds a name to a function with a typed input and output:

<!-- snippet: examples/flows-and-calls/main.go#job -->
```go
var Welcome = workflow.Define("welcome", func(ctx workflow.Ctx, name string) (string, error) {
	return "Hello " + name + ", your account is ready.", nil
})
```

[RunInline](https://pkg.go.dev/github.com/ubgo/workflow#RunInline) runs it in this process, with no server:

<!-- snippet: examples/flows-and-calls/main.go#run-job -->
```go
msg, err := workflow.RunInline(ctx, Welcome, "alice")
if err != nil {
	return err
}
fmt.Fprintln(w, msg)
```

```text
Hello alice, your account is ready.
```

The name is permanent, because saved runs are found by it. The function gets a [workflow.Ctx](https://pkg.go.dev/github.com/ubgo/workflow#Ctx), which is also a `context.Context`.

## Add saved calls

When some of the work must not be repeated, put each piece in a call:

<!-- snippet: examples/flows-and-calls/main.go#flow -->
```go
type Order struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

func Checkout(w io.Writer, bank *Bank, courier *Courier) workflow.Flow[Order, string] {
	return workflow.Define("checkout", func(ctx workflow.Ctx, o Order) (string, error) {
		fmt.Fprintln(w, "the function starts at the top")

		charge, err := workflow.Do(ctx, "charge", Charge{bank}, o)
		if err != nil {
			return "", err
		}
		day, err := workflow.Run(ctx, "day", func(ctx context.Context) (string, error) {
			return courier.NextDay(ctx)
		}, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		label, err := workflow.Do(ctx, "label", Book{courier}, Parcel{Order: o.ID, Day: day})
		if err != nil {
			return "", err
		}
		return charge + ", " + label, nil
	})
}
```

There are two calls for work:

- [Do](https://pkg.go.dev/github.com/ubgo/workflow#Do) runs an **action**: a reusable type with a permanent name. Its input is saved and compared each time the flow continues. Use it for every effect outside your program: a charge, an email, a booking you may not repeat.
- [Run](https://pkg.go.dev/github.com/ubgo/workflow#Run) runs a function you write in place. It has no input to compare. Use it for small things: read the time, a random number or a row. Its id must be unique in the flow, so in a loop use `Do`.

The first argument after `ctx` is the call's **id**. It names this place in the code: 1 to 128 letters, digits and `._-:@+=`, with no spaces. The name of a flow follows the same rule.

Above, the charge and the booking are a `Do`. Asking for the next day with a free van changes nothing, so it is a `Run`.

## Write an action

Any type with `Name` and `Run` is an [Action](https://pkg.go.dev/github.com/ubgo/workflow#Action), so an action package does not import this library unless it needs something from it:

<!-- snippet: examples/flows-and-calls/main.go#action -->
```go
type Charge struct{ bank *Bank }

func (Charge) Name() string { return "payments.charge" }

func (c Charge) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	return c.bank.Charge(ctx, key, o.Cents)
}

func (Charge) Keyed() bool { return true }
```

An action gets a plain `context.Context`, so it cannot make saved calls itself. It also gets its own copy of the input.

These methods are optional. Each one is a promise you make about the action:

| Method | It says | What it changes |
|---|---|---|
| `Keyed() bool` | the action sends its `CallKey` to the provider, or is as safe to repeat without it | [Keyed](https://pkg.go.dev/github.com/ubgo/workflow#Keyed) is saved with the call, so a person who repeats it later knows that the work is not done twice while the provider remembers the key. The link explains an action that never reads it |
| `ReadOnly() bool` | it only reads ([ReadOnlyAction](https://pkg.go.dev/github.com/ubgo/workflow#ReadOnlyAction)) | a dry run runs it for real |
| `NoEffect() bool` | it changes nothing outside, but must not run in a rehearsal ([NoEffectAction](https://pkg.go.dev/github.com/ubgo/workflow#NoEffectAction)) | saved with the call: there is nothing to undo |
| `CanDryRun() bool` and `DryRun(ctx, in)` | it can rehearse itself | a dry run calls `DryRun`, see [DryRunner](https://pkg.go.dev/github.com/ubgo/workflow#DryRunner) |

A new release may take a promise back. A call that waits for its next try then counts as one that never made it, so `undo` and a reset see it. A call that has ended keeps what was said of it, so look by hand at what those did.

<!-- snippet: examples/flows-and-calls/main.go#optional -->
```go
// Rate only reads, so a rehearsal runs it for real.
type Rate struct{}

func (Rate) Name() string                                         { return "rates.read" }
func (Rate) Run(ctx context.Context, cur string) (float64, error) { return 1.25, nil }
func (Rate) ReadOnly() bool                                       { return true }

// Mail can rehearse itself.
type Mail struct{ w io.Writer }

func (Mail) Name() string    { return "mail.send" }
func (Mail) Keyed() bool     { return true }
func (Mail) CanDryRun() bool { return true }
func (m Mail) Run(ctx context.Context, to string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("mail.send: called outside a flow, so there is no key")
	}
	fmt.Fprintln(m.w, "mail sent to", to, "with key", key)
	return "sent", nil
}
func (m Mail) DryRun(ctx context.Context, to string) (string, error) {
	fmt.Fprintln(m.w, "would mail", to)
	return "not sent", nil
}
```

With the option [DryRun](https://pkg.go.dev/github.com/ubgo/workflow#DryRun), `RunInline` rehearses a flow with these two actions and prints:

```text
would mail alice@example.com
```

An action that offers none of this fails a rehearsal with `ErrNoDryRun`. For a `Run` that only reads, pass the option [ReadOnly](https://pkg.go.dev/github.com/ubgo/workflow#ReadOnly).

## What is saved, and when

Here the process stops while it talks to the courier. A second `RunInline` names the same run and continues it from a folder:

<!-- snippet: examples/flows-and-calls/main.go#twice -->
```go
order := Order{ID: "o-17", Cents: 4000}
flow := Checkout(w, bank, courier)
saved := workflow.Observe(func(o workflow.Observed) {
	if o.Record.Key != "" {
		fmt.Fprintln(w, "  saved", o.Record.Key, o.Record.Status)
	}
})

// The process is stopped while it talks to the courier.
_, err := workflow.RunInline(first, flow, order, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("order-17"), saved)
fmt.Fprintln(w, "stopped:", err)

// The next process names the same run and goes on.
out, err := workflow.RunInline(ctx, flow, order, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("order-17"), saved)
fmt.Fprintln(w, "done:", out, err)
fmt.Fprintln(w, "charges made:", bank.made)
```

```text
the function starts at the top
  saved charge#0 running
  saved charge#0 done
  saved day#0 running
  saved day#0 done
  saved label#0 running
stopped: context canceled
the function starts at the top
  saved label#0 running
  saved label#0 done
done: ch_1, label for o-17 on monday <nil>
charges made: 1
```

Each call is saved twice: as `running` before its work starts, with its input, and as `done` or `failed` when it ends, with its result or error. `charge#0` is the call's place in the history: the id, and how often it was used before.

Look at the second start. The function ran **again from the top**. One such run of the function is a **pass**. In the second pass `Do(ctx, "charge", ...)` did not charge: it returned the saved `ch_1` at once. The courier call was `running` with no result, so it ran again.

A pass also ends when the flow waits: a sleep, a signal, the delay before a retry. The next pass starts at the top too. Two things follow:

- Code between calls runs on every pass. Keep it to decisions on the input and on call results. [Determinism](determinism.md) explains this rule.
- A result must survive JSON. The flow always gets the value read back from its saved form, on the first pass too. An unexported field is lost, every time and not only after a restart. Text that is not valid UTF-8, also from a `MarshalText`, is refused: the call fails with `ErrUnsaved`, though its work was done. Raw JSON in a result keeps half of a character, such as `"\ud83d"`, as it was sent, and a Go string that reads it has U+FFFD there. Put binary in a `[]byte`.

## CallKey: why a call can run twice

There is one moment no library can close. The bank took the money, and the process dies before the answer is saved. The call is still `running`, so the next pass runs it again.

The bank can close it, when both requests carry one name. [CallKey](https://pkg.go.dev/github.com/ubgo/workflow#CallKey) is that name. It is the same on every try and in every process, so send it as the provider's idempotency key, as `Charge` does above. The example stops a process at that exact moment, once with the key and once without:

```text
with-key: alice was charged 1 time(s)
without-key: alice was charged 2 time(s)
```

In a `Do` the key is made from the run, the id, the input and the number of equal requests before it. So two different orders never share a key. In the body of a plain job, `CallKey(ctx)` gives the job's one key.

A key is for **one request**. A provider that gets two requests under one key takes the second for a repeat: it sends back the saved answer of the first, or an error, and the second mail is never sent. So a plain job, and an action, is for one request. Make each of two requests a `Do`. An ending of your own, such as `key + "/desk"`, keeps the two apart at the provider, but a no after the first one still [speaks for both](errors-and-retries.md#what-a-definite-no-means).

If your provider takes no key, let the action first look up whether the work was done, for example by the order's id.

## Timeout

[Timeout](https://pkg.go.dev/github.com/ubgo/workflow#Timeout) limits each try of a call:

<!-- snippet: examples/flows-and-calls/main.go#timeout -->
```go
return workflow.Do(ctx, "report", slow, month, workflow.Timeout(20*time.Millisecond))
```

```text
error: report#0: workflow: timed out: no answer within 20ms (an action that ignores its context may still be running)
is ErrTimeout: true
the first try ended later, with a report nobody reads
```

The try fails on time, but Go cannot stop a goroutine. The action's context is cancelled, and an action that ignores it goes on, as the last line shows. A retry may then run beside it. Pass the context to every request you make, and send the `CallKey`, which both tries share.

On `Define`, `Timeout` limits the whole run, all its waits included. The run ends `cancelled`: it gives nothing back and takes no reset. So [a flow that moves money](giving-back.md#what-goes-together) has none.

## Hooks and observers

You can watch calls without touching the flow. A [Hook](https://pkg.go.dev/github.com/ubgo/workflow#Hook) runs before and after each try that really runs:

<!-- snippet: examples/flows-and-calls/main.go#hooks -->
```go
timing := workflow.Hook(workflow.Hooks{
	Before: func(ctx context.Context, c workflow.CallInfo) context.Context {
		fmt.Fprintln(w, "try starts:", c.Key, c.Action)
		return ctx
	},
	After: func(ctx context.Context, c workflow.CallInfo, r workflow.CallResult) {
		fmt.Fprintln(w, "try ended:", c.Key, "error:", r.Err)
	},
})
```

```text
try starts: charge#0 payments.charge
try ended: charge#0 error: <nil>
try starts: day#0 
try ended: day#0 error: <nil>
try starts: label#0 courier.book
try ended: label#0 error: <nil>
```

The second call is a `Run`, which has no action name.

`Before` may add values to the action's context, such as a trace span. A hook cannot refuse or fail a call.

An observer, set with [Observe](https://pkg.go.dev/github.com/ubgo/workflow#Observe), sees each record as it is saved and each change of the run's status. The `saved` lines above came from one. It must not block.

## Pitfalls

- **An effect between calls.** An email sent in the function itself, outside any call, goes out on every pass. Put it in a `Do`.
- **No key.** Without `CallKey` a crash at the wrong moment repeats the effect. This is rare, so tests rarely show it.
- **A call inside a call.** A `Run` function gets a plain context. If you use the flow's `ctx` there, the run fails with `ErrMisuse`.
- **A timeout is not a no.** After `ErrTimeout` you do not know whether the work was done.
- **A new name.** Renaming a flow, an action or an id cuts the link to saved runs. See [Versions](versions.md).

## Next

- [Determinism](determinism.md): the one rule for the code between calls.
- [Errors and retries](errors-and-retries.md): what happens when a call fails.
- [Running inline](inline.md): the options of `RunInline`.
