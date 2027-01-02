# Waiting

Alice paid 42.50 for a taxi and wants it back. Bob has to say yes. He may answer in a minute, on Tuesday, or never. The code that pays Alice should read as if he answered at once, and no program should sit there holding a connection until he does.

A flow waits for him in one line. The run is saved, the function stops, and nothing runs until an answer arrives. Then the function runs again from its top, gets back everything it had saved, and goes on after the wait.

## Ask a person

An answer reaches a run as a **signal**: a name and a type.

<!-- snippet: examples/waiting/main.go#signal -->
```go
// Decision is what Bob answers.
type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

// Approval carries a Decision into a waiting run.
var Approval = workflow.NewSignal[Decision]("approval")
```

The flow lists the signals it takes in [`Accepts`](https://pkg.go.dev/github.com/ubgo/workflow#Accepts), and takes one with [`Wait`](https://pkg.go.dev/github.com/ubgo/workflow#Wait).

<!-- snippet: examples/waiting/main.go#expense -->
```go
// Expense is what Alice wants back.
type Expense struct {
	ID    string `json:"id"`
	Who   string `json:"who"`
	Cents int64  `json:"cents"`
}

// Approve asks Bob and gives him two days.
var Approve = workflow.Define("expense.approve", func(ctx workflow.Ctx, e Expense) (string, error) {
	question := fmt.Sprintf("Pay %s %d.%02d for %s?", e.Who, e.Cents/100, e.Cents%100, e.ID)
	if err := workflow.Event(ctx, "asked", question); err != nil {
		return "", err
	}
	d, err := workflow.Wait(ctx, "approval", Approval, workflow.Timeout(48*time.Hour))
	switch {
	case errors.Is(err, workflow.ErrTimeout):
		return "nobody answered in time", nil
	case err != nil:
		return "", err
	case !d.Approved:
		return "refused by " + d.By, nil
	}
	return "approved by " + d.By, nil
}, workflow.Accepts(Approval))
```

The [`Event`](https://pkg.go.dev/github.com/ubgo/workflow#Event) before the wait saves one line in the run's history. It is what a person sees who asks "what is this run waiting for?", so write the question there, in words.

Here we run the flow with [`RunInline`](https://pkg.go.dev/github.com/ubgo/workflow#RunInline), in this process and with no server. [`Answers`](https://pkg.go.dev/github.com/ubgo/workflow#Answers) gives it a function that plays Bob. It is asked with a [`Waiting`](https://pkg.go.dev/github.com/ubgo/workflow#Waiting), which holds the event's text, and it returns the answer as JSON.

<!-- snippet: examples/waiting/main.go#answers -->
```go
// bob answers what the run asks. A real one would print the question and read a
// line from the terminal.
func bob(w io.Writer) workflow.InlineOption {
	return workflow.Answers(func(_ context.Context, asked workflow.Waiting) ([]byte, error) {
		fmt.Fprintf(w, "bob is asked: %s (signal %s, call %s)\n", asked.Event, asked.Signal, asked.Key)
		return json.Marshal(Decision{Approved: true, By: "bob"})
	})
}
```

<!-- snippet: examples/waiting/main.go#run -->
```go
out, err := workflow.RunInline(ctx, Approve, e, bob(w))
if err != nil {
	return err
}
fmt.Fprintln(w, out)
```

<!-- snippet: examples/waiting/output.txt#run -->
```text
bob is asked: Pay alice 42.50 for taxi-7? (signal approval, call approval#0)
approved by bob
```

The full program is in [examples/waiting](../../examples/waiting/main.go).

## Waiting is not an error

Bob is not always there. Return [`ErrWaiting`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables) from `Answers`, or give no `Answers` at all, and `RunInline` returns with that error. With a [`Store`](https://pkg.go.dev/github.com/ubgo/workflow#Store) the run is kept in a folder, and a later process goes on with it.

<!-- snippet: examples/waiting/main.go#later -->
```go
saved := []workflow.InlineOption{workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("taxi-7")}

// Monday: nobody is there to answer, so the run is saved and RunInline returns.
_, err := workflow.RunInline(ctx, Approve, e, saved...)
fmt.Fprintln(w, "monday:", err)
fmt.Fprintln(w, "still waiting:", errors.Is(err, workflow.ErrWaiting))

// Tuesday, another process: the same run goes on.
out, err := workflow.RunInline(ctx, Approve, e, append(saved, bob(w))...)
fmt.Fprintln(w, "tuesday:", out, err)
```

<!-- snippet: examples/waiting/output.txt#later -->
```text
monday: workflow: the run is waiting for signal approval
still waiting: true
bob is asked: Pay alice 42.50 for taxi-7? (signal approval, call approval#0)
tuesday: approved by bob <nil>
```

The error is for the caller of `RunInline`, who has no result yet. The flow itself never sees it. While the run waits, `Wait` does not return at all: the function is stopped right there, and the lines below it do not run. So `if err != nil` after a `Wait` is only about real ends: the time ran out, or something is wrong. You never write a check for "not yet".

One thing does run at each stop: a `defer`. It runs every time the function stops at a wait, not only at the end of the run. Use it to unlock or close something, never to send a mail or to write "finished".

## When nobody answers

[`Timeout`](https://pkg.go.dev/github.com/ubgo/workflow#Timeout) on a `Wait` ends it with [`ErrTimeout`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables). The time counts from the moment the run first reached the wait, and the deadline is saved, so a restart does not start it again. An answer that comes at or after the deadline does not count, even if the run looks at it late.

To try this without waiting two days, give the run a fake [`Clock`](https://pkg.go.dev/github.com/ubgo/workflow#Clock). `RunInline` moves it forward to the next moment something is due.

<!-- snippet: examples/waiting/main.go#timeout -->
```go
func runTimeout(ctx context.Context, w io.Writer, e Expense) error {
	friday := clock.NewFake(time.Date(2026, 3, 6, 9, 0, 0, 0, time.UTC))
	out, err := workflow.RunInline(ctx, Approve, e, workflow.Clock(friday))
	fmt.Fprintf(w, "%s: %s\n", friday.Now().Format("Mon 15:04"), out)
	return err
}
```

<!-- snippet: examples/waiting/output.txt#timeout -->
```text
Sun 09:00: nobody answered in time
```

What the wait took, or that it timed out, is saved. Every later pass over the function gets the same answer from it.

## The first of several things

An order is held until it is paid, or cancelled, or three days old. [`Select`](https://pkg.go.dev/github.com/ubgo/workflow#Select) waits for all of them, and runs the case of the one that came first. The signals may have different types.

<!-- snippet: examples/waiting/main.go#select -->
```go
// Paid and Cancelled are the two things that may happen to an open order.
var (
	Paid      = workflow.NewSignal[string]("paid")
	Cancelled = workflow.NewSignal[string]("cancelled")
)

// Hold keeps an order for three days: until it is paid, cancelled or too old.
var Hold = workflow.Define("order.hold", func(ctx workflow.Ctx, order string) (string, error) {
	return workflow.Select(ctx, "ending",
		workflow.On(Paid, func(ctx workflow.Ctx, receipt string) (string, error) {
			return "ship " + order + ", receipt " + receipt, nil
		}),
		workflow.On(Cancelled, func(ctx workflow.Ctx, reason string) (string, error) {
			return "drop " + order + ": " + reason, nil
		}),
		workflow.OnTimeout(72*time.Hour, func(ctx workflow.Ctx) (string, error) { // a payment may come a little late: see "Before you pay back"
			return "drop " + order + ": not paid in three days", nil
		}),
	)
}, workflow.Accepts(Paid, Cancelled))
```

Run once with a customer who pays, and once with one who does nothing:

<!-- snippet: examples/waiting/output.txt#select -->
```text
ship order-42, receipt r-1
drop order-42: not paid in three days
```

The choice is one saved decision, so a restart never picks another case. A case function gets the flow's `Ctx` and may make saved calls of its own. A signal that lost stays kept: a later wait on `cancelled` would still get it.

After a deploy or an outage the run may find both signals. Then the one that was kept **first** counts, whatever the order of the cases in your code. A payment that was kept on the fourth day does not count, even when no worker ran before that.

A group of children is such a signal too: `workflow.On(group.Done(), …)`. So a flow can [take messages while slow work goes on](../libraries/update.md#while-slow-work-goes-on).

## Early signals, late signals

A signal may arrive before the flow gets to its wait: Bob approves while the run still sleeps. It is **kept**, and the wait takes it the moment it is reached. Signals of one name are taken in the order they came, each by one wait.

Sometimes an old answer must not count. This flow asks for the sales figures of each month. If somebody sends January twice, the second one must not be read as February. [`SinceReached`](https://pkg.go.dev/github.com/ubgo/workflow#SinceReached) makes a wait take only what came after the run reached it.

<!-- snippet: examples/waiting/main.go#monthly -->
```go
// Report asks for the figures of each month, and takes only figures that came
// after it asked. They come within five days or not at all.
var Report = workflow.Define("figures.quarter", func(ctx workflow.Ctx, months []string) (string, error) {
	got := ""
	for _, m := range months {
		n, err := workflow.Wait(ctx, "figures", Figures, workflow.SinceReached(), workflow.Timeout(5*24*time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			got += m + ": missing. "
			continue
		}
		if err != nil {
			return "", err
		}
		got += fmt.Sprintf("%s: %d. ", m, n)
	}
	return got, nil
}, workflow.Accepts(Figures))

// Figures are one month's sales.
var Figures = workflow.NewSignal[int]("figures")
```

It does not help against a January that comes **late**. When its five days are over, the flow asks for February, and takes the next figure for it. If that can happen, put the month in the value, and wait again when it is another. [`Send`](https://pkg.go.dev/github.com/ubgo/workflow#Send) has an example. A reset needs the same, since it offers the old answers again.

### Before you pay back

An answer that comes after the deadline is kept too, but the wait that ended never reads it. For Bob's yes that is fine: too late is too late. For something that **happened** it is not. An order waits two days for the warehouse. The parcel leaves on the third day, and the flow must not pay the money back as if it were still there. So look once more, right before the refund:

<!-- snippet: examples/waiting/main.go#last-look -->
```go
// Shipped comes from the warehouse, with the number of the parcel.
var Shipped = workflow.NewSignal[string]("shipped")

// Deliver charges, gives the warehouse two days, and pays the money back when
// nothing was shipped.
func Deliver(charge, refund workflow.Action[string, string]) workflow.Flow[string, string] {
	return workflow.Define("order.deliver", func(ctx workflow.Ctx, order string) (string, error) {
		payment, err := workflow.Do(ctx, "charge", charge, order)
		if err != nil {
			return "", err
		}
		charged, _ := workflow.LastCall(ctx)

		parcel, err := workflow.Wait(ctx, "shipped", Shipped, workflow.Timeout(48*time.Hour))
		if errors.Is(err, workflow.ErrTimeout) { // it may have come after the deadline: look once more
			parcel, err = workflow.Wait(ctx, "last-look", Shipped, workflow.Timeout(-1))
		}
		switch {
		case errors.Is(err, workflow.ErrTimeout):
			_, err = workflow.Do(workflow.Compensating(ctx, charged), "refund", refund, payment,
				workflow.Retry(workflow.RetryPolicy{Attempts: 10, Initial: time.Second, Max: 5 * time.Minute}))
			return "not shipped, paid back", err
		case err != nil:
			return "", err
		}
		return "shipped as " + parcel, nil
	}, workflow.Accepts(Shipped))
}
```

The second wait has a time limit below zero. It takes any signal that is there already, also one that came in this very moment, and otherwise ends at once with `ErrTimeout`.

<!-- snippet: examples/waiting/output.txt#last-look -->
```text
Sun 09:00: not shipped, paid back
```

A signal that comes while the refund itself runs is still too late, and the warehouse is not told: `Send` returns nil when a signal is **kept**, not when it is read. If that must never happen, let the warehouse decide. Ask it in a call to stop the parcel, and pay back only when it says that it did. Or let it ask first with [`update.Ask`](https://pkg.go.dev/github.com/ubgo/workflow/update#Ask), which brings back an answer of the flow, and ship only on a yes.

## How an answer reaches a run

With `RunInline` it is the `Answers` function, as above. When runs live on a server, your web handler calls [`Send`](https://pkg.go.dev/github.com/ubgo/workflow#Send) with the run, the signal and the value. The host keeps the signal, wakes the run, and a worker goes on with it. A [`DeliveryID`](https://pkg.go.dev/github.com/ubgo/workflow#DeliveryID), such as the id of a webhook, makes a second delivery of the same message count once. The run remembers the id as long as [its history](#runs-that-live-for-months) of the time the signal was taken. [Workers and storage](../start/workers.md) shows such a host. The flow does not change.

A signal the flow does not list in `Accepts` is refused where it is sent, by a program that has the flow. A program with only a `Ref` [asks when it starts](../start/production.md#when-the-web-server-is-a-program-of-its-own). A flow that waits for one it forgot to list fails at the wait and says so:

<!-- snippet: examples/waiting/output.txt#forgot -->
```text
approval#0: workflow: the flow does not accept this signal: approval (add it to the flow's Accepts)
```

A waiting run remembers the signal's name. Renaming the Go type `Decision`, or moving it to another package, changes nothing. If you want the type to be part of what is remembered, give it a name that you own: `Approval.TypeName("decision")`. See [`TypeName`](https://pkg.go.dev/github.com/ubgo/workflow#Signal.TypeName). Changing that name later stops the runs that wait under the old one.

## Wait for time

[`Sleep`](https://pkg.go.dev/github.com/ubgo/workflow#Sleep) is a wait with no signal. The run keeps the date it wakes at, and nothing is held meanwhile.

<!-- snippet: examples/waiting/main.go#sleep -->
```go
// Remind writes to a new customer a week after they joined.
var Remind = workflow.Define("customer.remind", func(ctx workflow.Ctx, name string) (string, error) {
	if err := workflow.Sleep(ctx, "first-week", 7*24*time.Hour); err != nil {
		return "", err
	}
	return "how is it going, " + name + "?", nil
})
```

<!-- snippet: examples/waiting/main.go#sleep-run -->
```go
monday := clock.NewFake(time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC))
out, err := workflow.RunInline(ctx, Remind, "maria", workflow.Clock(monday))
fmt.Fprintf(w, "%s: %s\n", monday.Now().Format(time.DateOnly), out)
```

<!-- snippet: examples/waiting/output.txt#sleep -->
```text
2026-03-09: how is it going, maria?
```

With the real clock and no store, `RunInline` really waits that week. With a store it returns `ErrWaiting`, and somebody has to run it again after the date. A server does that by itself.

## Until a date

`Sleep` and `Timeout` take a length of time. For "three days before the contract ends", ask the clock in a saved call and wait for the difference. A flow must not ask it anywhere else, because the next pass would get another answer.

<!-- snippet: examples/waiting/main.go#until -->
```go
// Contract ends on a date.
type Contract struct {
	Customer string    `json:"customer"`
	Ends     time.Time `json:"ends"`
}

// Renewed says that a customer signed again.
var Renewed = workflow.NewSignal[string]("renewed")

// Renewal reminds a customer three days before the contract ends, and waits
// for the signature until the end. now is time.Now, or a test's clock.
func Renewal(now func() time.Time) workflow.Flow[Contract, string] {
	// left is the time until a date. It asks the clock in a saved call, so every
	// later pass gets the same answer.
	left := func(ctx workflow.Ctx, id string, date time.Time) (time.Duration, error) {
		t, err := workflow.Run(ctx, id, func(context.Context) (time.Time, error) { return now(), nil }, workflow.ReadOnly())
		return max(date.Sub(t), time.Millisecond), err // never 0: Timeout(0) waits for ever
	}
	return workflow.Define("contract.renewal", func(ctx workflow.Ctx, c Contract) (string, error) {
		d, err := left(ctx, "now", c.Ends.AddDate(0, 0, -3))
		if err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "until-reminder", d); err != nil {
			return "", err
		}
		if err := workflow.Event(ctx, "reminded", c.Customer+", your contract ends soon"); err != nil {
			return "", err
		}
		if d, err = left(ctx, "now-again", c.Ends); err != nil {
			return "", err
		}
		by, err := workflow.Wait(ctx, "renewed", Renewed, workflow.Timeout(d))
		if errors.Is(err, workflow.ErrTimeout) {
			return "ended", nil
		}
		return "renewed by " + by, err
	}, workflow.Accepts(Renewed))
}
```

<!-- snippet: examples/waiting/output.txt#until -->
```text
2026-03-31 00:00: ended
```

- **Ask again before each wait.** A length counts from the moment the run reaches the wait. If no worker ran for a week, two waits of 26 and 3 days can end up to a week late. With the clock read anew, the second one is shorter and the end stays on its date.
- **Never give `Timeout` a zero.** `Timeout(0)` means "wait for ever". A date that is over gives a value below zero, and then the wait ends at once with `ErrTimeout`. A date that is over at this very moment gives zero, so the example takes a millisecond at least. `Sleep` with zero or less goes on at once.
- **Work by the day in a place** needs a [zone](schedules-and-limits.md#the-night-the-clock-changes). Compute the date first, then the difference.

## Runs that live for months

Every time a run wakes it reads its whole history. A subscription that charges once a month for years would read more each time, and a run has a limit on how much it saves. So let it start afresh now and then with [`ContinueAsNew`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.ContinueAsNew).

<!-- snippet: examples/waiting/main.go#subscription -->
```go
// Plan is all the next generation needs to know about the months before.
type Plan struct {
	Customer string `json:"customer"`
	Month    int    `json:"month"`
}

// Stop ends a subscription.
var Stop = workflow.NewSignal[string]("stop")

// Subscription charges once a month until the customer stops it. After every
// twelve months it goes on as a new generation.
func Subscription(charge workflow.Action[Plan, string]) workflow.Flow[Plan, string] {
	self := workflow.Ref[Plan, string]("subscription")
	return workflow.Define("subscription", func(ctx workflow.Ctx, p Plan) (string, error) {
		for range 12 {
			reason, err := workflow.Wait(ctx, "stop", Stop, workflow.Timeout(30*24*time.Hour))
			if err == nil {
				return fmt.Sprintf("stopped after %d months: %s (generation %d)", p.Month, reason, workflow.Info(ctx).Generation), nil
			}
			if !errors.Is(err, workflow.ErrTimeout) {
				return "", err
			}
			p.Month++
			if _, err := workflow.Do(ctx, "charge", charge, p); err != nil {
				return "", err
			}
		}
		return "", self.ContinueAsNew(ctx, p)
	}, workflow.Accepts(Stop))
}
```

<!-- snippet: examples/waiting/output.txt#subscription -->
```text
stopped after 26 months: moving abroad (generation 3)
```

`ContinueAsNew` acts like a `return`: it ends this **generation** of the run and starts the next one with the input you give it. Everything the next one must know goes into that input. [Children](children.md) that are still at work are cancelled, as at the end of the run, unless they were started with `Detach`. Wait for them first. A detached child that failed is reset alone from then on.

| The next generation keeps | It starts without |
|---|---|
| the run's id, and its key if it has one | the saved calls and their results |
| the signals that no wait has taken | the variables of the function, but for the input |
| the version of the code it started on ([Versions](versions.md)) | the count of calls: the first `charge` is `charge#0` again |
| the labels, its `Tick`, and the deadline of a `Timeout` given to `Define` | |

With [`Retention`](../start/production.md#retention) the history of a generation goes too, once it ended longer ago than that, though the run lives on. With it go the ids of the signals that its waits took: a webhook that comes again after that counts as a new one. A signal that no wait has taken keeps its id. So let the retention be longer than your sender repeats itself. A month is plenty.

**When to go on.** Each pass reads the history of the generation, so a short one is faster. Some hundred records are fine, and each call, wait and signal is one. If the flow is to wait for long, wait first and then go on: a generation that waits at its top [keeps the version of the day it began](versions.md#runs-that-go-on-for-years). The function does not see how many there are, so count the rounds of the loop, as above. At [2,000 records](../reference/limits.md) a line on the run's page warns, and at 20,000 the run fails. That second limit counts the calls and the waits, not the signals.

`self` is a [`Ref`](https://pkg.go.dev/github.com/ubgo/workflow#Ref): a flow cannot use its own variable while it is being defined, so it names itself. A flow in a package variable does the same inside its function: `return "", workflow.Ref[Plan, string]("subscription").ContinueAsNew(ctx, p)`. [`Info`](https://pkg.go.dev/github.com/ubgo/workflow#Info)`(ctx).Generation` counts from 1.

## Pitfalls

- **`time.Sleep` in a flow.** It holds the process and is forgotten at a restart. Use `Sleep`. For the same reason, never wait on a Go channel for a person.
- **A `defer` that tells somebody.** It runs at each stop. Put the message in a call at the end of the function.
- **A lock held over a wait.** Unlock with `defer`, or the next pass finds it locked.
- **One signal name for two questions.** Two people see the first question, and both answer. The second answer is taken by the second question, which nobody has seen. `SinceReached` does not help when a person thinks for long: the answer is given after the second question was reached. Use a name for each question. Or put what was asked into the value, such as the number of the bill, and let the flow wait again when it is another: [the example of `Send`](https://pkg.go.dev/github.com/ubgo/workflow#example-Send) does it. `Answers` and the [admin page](../guides/admin.md) need neither: they give each answer to the wait that they showed.
- **A refund right after `ErrTimeout`.** The signal may have come a little late. [Look once more](#before-you-pay-back) first.
- **Waiting in a `Go` branch.** It is refused. Work that waits beside other work is a [child run](children.md).
- **A year of work in one generation.** Use `ContinueAsNew` after a number of rounds you choose, and call it at the end of a round, after every call of that round.

## Next

- [Children, branches and groups](children.md): waiting for other runs.
- [Flows and calls](flows-and-calls.md): what is saved, and why the function runs again from its top.
- [Versions](versions.md): changing the code while runs wait.
