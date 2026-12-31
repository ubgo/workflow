# Your first flow

Bob paid 240 EUR for a hotel and wants the money back. His manager Maria must say yes first. She may answer in a minute or tomorrow. The program must ask her once, wait without holding anything, survive a restart, and pay once. This page builds that flow and uses it to explain the words of the library. The whole program is [examples/first-flow](../../examples/first-flow/main.go).

## Flow

A flow is a Go function with a name, an input and an output, that the library can stop and continue. You make one with [`workflow.Define`](https://pkg.go.dev/github.com/ubgo/workflow#Define).

<!-- snippet: examples/first-flow/main.go#flow -->
```go
var Expense = workflow.Define("expense", func(ctx workflow.Ctx, r Report) (string, error) {
	if err := tell(ctx, r.Manager, fmt.Sprintf("please approve %d EUR for %s", r.Euros, r.Who)); err != nil {
		return "", err
	}
	d, err := workflow.Wait(ctx, "approval", Approval, workflow.Timeout(48*time.Hour))
	if errors.Is(err, workflow.ErrTimeout) {
		return "nobody answered", nil
	}
	if err != nil {
		return "", err
	}
	if !d.Approved {
		return "refused by " + d.By, nil
	}
	return workflow.Do(ctx, "pay", Pay{}, Payment{Report: r.ID, To: r.Who, Euros: r.Euros})
}, workflow.Accepts(Approval))
```

It reads from top to bottom, like the rule it stands for: tell the manager, wait up to two days, then pay or not. There is no state table and no handler for "the answer came". `if` and `return` do that work.

The name `"expense"` is permanent, because saved runs are found by it. A flow with no saved call inside is allowed too: that is a plain job.

## Call

A call is one thing a flow does that is saved when it finishes. The flow above makes three: `tell` (inside the helper), `approval` and `pay`. Each has an id, the string after `ctx`.

When a run continues, the function runs again from the top. A finished call returns its saved result at once and does nothing. The first unfinished call is where the real work goes on.

## Action

An action is a reusable job with a permanent name and a typed input and output. Any type with these two methods is one, so the package that holds it does not have to import `workflow`.

<!-- snippet: examples/first-flow/main.go#action -->
```go
type Payment struct {
	Report string `json:"report"`
	To     string `json:"to"`
	Euros  int    `json:"euros"`
}

// Pay sends money to a person.
type Pay struct{}

func (Pay) Name() string { return "bank.pay" }
func (Pay) Keyed() bool  { return true } // Run sends its CallKey

func (Pay) Run(ctx context.Context, p Payment) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("bank.pay: called outside a flow, so there is no key")
	}
	err := request(key, "bank: paid %d EUR to %s\n", p.Euros, p.To)
	return "tx_" + p.Report, err
}
```

[`workflow.Do`](https://pkg.go.dev/github.com/ubgo/workflow#Do) runs an action as a saved call. A call can run twice, when the process dies before the result is saved. So `Pay` sends its [`CallKey`](https://pkg.go.dev/github.com/ubgo/workflow#CallKey), which is the same each time, and the bank pays once. `Keyed` says that it does. (`request` prints in place of a real request.) The compiler checks that the input fits: give `Pay` a `Report` and the program does not build.

## Run

A run is one execution of a flow with one input, from start to end. Bob's report 7 is a run, and report 8 is another. Here one is started with [`workflow.RunInline`](https://pkg.go.dev/github.com/ubgo/workflow#RunInline), which executes it in the calling process:

<!-- snippet: examples/first-flow/main.go#run -->
```go
report := Report{ID: "7", Who: "bob", Manager: "maria", Euros: 240}
store := workflow.Store(filestore.Dir(dir))

result, err := workflow.RunInline(ctx, Expense, report, store, workflow.RunIDOf("expense-7"))
fmt.Fprintf(w, "monday: result %q, error: %v\n", result, err)
```

Maria has not answered, so the run cannot finish. `RunInline` saves it and returns an error that matches [`ErrWaiting`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables). Nothing is left running: no goroutine, no process.

## Signal

A signal is a typed message from outside into one run. It has a name and a payload type:

<!-- snippet: examples/first-flow/main.go#signal -->
```go
type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

var Approval = workflow.NewSignal[Decision]("approval")
```

The flow lists it in [`workflow.Accepts`](https://pkg.go.dev/github.com/ubgo/workflow#Accepts) and takes it with [`workflow.Wait`](https://pkg.go.dev/github.com/ubgo/workflow#Wait). In a web app, the handler behind Maria's button sends the signal with [`workflow.Send`](https://pkg.go.dev/github.com/ubgo/workflow#Send) through the host that runs the flows, see [Workers and storage](workers.md). With `RunInline` the answer comes from the option [`workflow.Answers`](https://pkg.go.dev/github.com/ubgo/workflow#Answers), a function that is asked what to say. On Tuesday the program runs again:

<!-- snippet: examples/first-flow/main.go#answer -->
```go
yes := workflow.Answers(func(ctx context.Context, asked workflow.Waiting) ([]byte, error) {
	return []byte(`{"approved": true, "by": "maria"}`), nil
})
result, err = workflow.RunInline(ctx, Expense, report, store, workflow.RunIDOf("expense-7"), yes)
fmt.Fprintf(w, "tuesday: result %q, error: %v\n", result, err)
```

The two days together print this:

<!-- snippet: examples/first-flow/testdata/output.txt -->
```text
log: telling maria
mail to maria: please approve 240 EUR for bob
monday: result "", error: workflow: the run is waiting for signal approval
log: telling maria
log: telling maria
bank: paid 240 EUR to bob
tuesday: result "tx_7", error: <nil>
```

Look at the lines in turn. Maria got one mail, because `tell` was saved on Monday. Bob was paid once. But `log: telling maria` appears three times: that line is ordinary code between the calls, and the function ran from the top once on Monday and twice on Tuesday, before and after the answer. So put work with an effect in a call, and keep only decisions outside.

## Store

A store is where the calls of a run are saved. It decides what a run survives. With no store option they are in memory and end with `RunInline`. The program above uses a folder, through [`filestore.Dir`](https://pkg.go.dev/github.com/ubgo/workflow/filestore#Dir), so the run survives the process. The flow is the same in both.

## Schedule and worker

Two more words, for later. A schedule starts runs of a flow at set times, such as every night at two. A worker is a process that runs the flows other processes started, and several workers share the work. [Workers and storage](workers.md) shows both.

## The ctx of a flow

The function gets a [`workflow.Ctx`](https://pkg.go.dev/github.com/ubgo/workflow#Ctx) and not a `context.Context`. It is a `context.Context` with one thing more: it knows the run. So it goes in one direction only.

<!-- snippet: examples/first-flow/main.go#helpers -->
```go
// tell makes a saved call, so it asks for a workflow.Ctx.
func tell(ctx workflow.Ctx, who, text string) error {
	logLine(ctx, "telling "+who) // a workflow.Ctx is a context.Context
	_, err := workflow.Do(ctx, "tell", Mail{}, Letter{To: who, Text: text})
	return err
}

// logLine is ordinary code. It knows nothing about flows.
func logLine(ctx context.Context, text string) {
	if ctx.Err() == nil {
		fmt.Fprintln(out, "log:", text)
	}
}
```

You can pass a `workflow.Ctx` to anything that takes a `context.Context`: an HTTP client, a database query, a logger. The saved calls ask for a `workflow.Ctx`, and only the library makes one. A helper that makes saved calls says so in its signature, as `tell` does.

The compiler refuses the other direction. This is a saved call in a web handler, where there is no run to save it in:

<!-- snippet: examples/first-flow/testdata/plain-ctx/main.go#wrong -->
```go
func handler(w http.ResponseWriter, r *http.Request) {
	_, _ = workflow.Run(r.Context(), "hello", func(ctx context.Context) (string, error) {
		return "hello", nil
	})
}
```

<!-- snippet: examples/first-flow/testdata/plain-ctx.txt -->
```text
main.go:13:22: cannot use r.Context() (value of interface type context.Context) as workflow.Ctx value in argument to workflow.Run: context.Context does not implement workflow.Ctx (missing method flowScope)
```

You see the same error in three more places, and each has its own fix:

- **Inside an action or a `Run` function.** They get a plain `context.Context`, since a saved call inside another one could not be replayed. Make the second call in the flow, after the first.
- **In a helper that takes `context.Context`.** Change its parameter to `workflow.Ctx`.
- **After `context.WithTimeout` or `context.WithValue`.** They return a plain `context.Context`:

<!-- snippet: examples/first-flow/testdata/timeout-ctx/main.go#wrong -->
```go
var Slow = workflow.Define("slow", func(ctx workflow.Ctx, id string) (string, error) {
	short, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return workflow.Run(short, "fetch", func(ctx context.Context) (string, error) {
		return fetch(ctx, id)
	})
})
```

<!-- snippet: examples/first-flow/testdata/timeout-ctx.txt -->
```text
main.go:16:22: cannot use short (variable of interface type context.Context) as workflow.Ctx value in argument to workflow.Run: context.Context does not implement workflow.Ctx (missing method flowScope)
```

For a time limit, give the call the option [`workflow.Timeout`](https://pkg.go.dev/github.com/ubgo/workflow#Timeout). To add a value, such as a tracing span, use [`workflow.WithValues`](https://pkg.go.dev/github.com/ubgo/workflow#WithValues), which returns a `workflow.Ctx`.

## The nine calls

| Call | What it does | More |
|---|---|---|
| [`Do`](https://pkg.go.dev/github.com/ubgo/workflow#Do) | Runs an action and saves its result | [Flows and calls](../concepts/flows-and-calls.md) |
| [`Run`](https://pkg.go.dev/github.com/ubgo/workflow#Run) | Runs a small function and saves its result: the time, a random number, a row | [Determinism](../concepts/determinism.md) |
| [`Go`](https://pkg.go.dev/github.com/ubgo/workflow#Go) | Runs a branch beside the rest of the flow; the calls inside it are what is saved | [Flows and calls](../concepts/flows-and-calls.md) |
| [`Call`](https://pkg.go.dev/github.com/ubgo/workflow#Call) | Runs another flow as a child and waits for its result | [Children](../concepts/children.md) |
| [`Spawn`](https://pkg.go.dev/github.com/ubgo/workflow#Spawn) | Starts one child per item of a list and does not wait | [Children](../concepts/children.md) |
| [`Sleep`](https://pkg.go.dev/github.com/ubgo/workflow#Sleep) | Stops the run for a time: a minute or a month | [Waiting](../concepts/waiting.md) |
| [`Wait`](https://pkg.go.dev/github.com/ubgo/workflow#Wait) | Waits for one signal, with a time limit if you give one | [Waiting](../concepts/waiting.md) |
| [`Select`](https://pkg.go.dev/github.com/ubgo/workflow#Select) | Waits for the first of several signals | [Waiting](../concepts/waiting.md) |
| [`Event`](https://pkg.go.dev/github.com/ubgo/workflow#Event) | Saves one line for people to read in the run's history | [Waiting](../concepts/waiting.md) |

Use `Do` for anything that has an effect outside, such as money or mail. Use `Run` for a small read that needs no action of its own.

## Pitfalls

- **An error from `Wait` is not "no answer yet".** When there is no answer, `Wait` does not return at all: the library stops the function there and runs it again later. `Wait` returns [`ErrTimeout`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables) when its time is over.
- **A `defer` in a flow runs every time the function stops**, also when it only stops to wait. Use it to release something, never to send a message.
- **A raw `go` statement must not make saved calls.** It compiles, but in a test it fails with [`ErrMisuse`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables). Use `workflow.Go`.
- **A forgotten `Accepts` ends the run as failed** at the `Wait`. List every signal the flow waits for.
- **Changing the calls of a flow stops the runs that wait in it.** Read [Versions](../concepts/versions.md) before you change a flow that has runs.

## Next

- [Workers and storage](workers.md): start runs from your app and let workers finish them, in memory or on a database.
- [Testing flows](testing.md): test the two days in a millisecond.
- [Flows and calls](../concepts/flows-and-calls.md): how a saved call is found again.
- [Running inline](../concepts/inline.md): the file store, a prompt for the person, and rehearsals.
