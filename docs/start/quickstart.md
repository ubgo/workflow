# Quickstart

Maria sells widgets. When an order comes in, her program charges the card and then books a courier. One day the program dies between the two steps. She starts it again, and the card is charged a second time. In this page you first run the charge alone, as a plain job. Then you write her whole program as a flow with two saved calls, and keep its run in files. That run goes on after it was killed, and charges once.

## Install

You need Go 1.24 or newer. In a module of your own:

```sh
go get github.com/ubgo/workflow@v0.3
```

The library imports the Go standard library and nothing else. Nothing here needs a database or a server. The third step keeps files and needs Linux, macOS or another Unix, because the file store uses their file locks.

The finished program of this page is [examples/quickstart](../../examples/quickstart/main.go). In a clone of the repository, `go run ./examples/quickstart` runs all three steps. Or copy the file into your module as `main.go` and write `go run .` wherever this page says `go run ./examples/quickstart`.

## The two steps

First the data: what comes in, and what comes out. Both are saved as JSON later, so they are plain structs with exported fields.

<!-- snippet: examples/quickstart/main.go#types -->
```go
type Order struct {
	ID    string `json:"id"`
	Cents int    `json:"cents"`
}

type Shipment struct {
	Charge string `json:"charge"`
	Label  string `json:"label"`
}
```

Then the two services. A type with a `Name` and a `Run` method is an action, a piece of work with a permanent name. These two only print; yours would call a payment provider and a courier. (`out` is standard output, `crash` is a flag we use at the end, and `request` prints in place of a real request.)

Both ask for the [`CallKey`](https://pkg.go.dev/github.com/ubgo/workflow#CallKey), a name for this one request, and send it along. A provider that gets the same key again does nothing twice. `Keyed` tells the library that the action does this.

<!-- snippet: examples/quickstart/main.go#charge -->
```go
// Charge takes the money of an order.
type Charge struct{}

func (Charge) Name() string { return "payments.charge" }
func (Charge) Keyed() bool  { return true } // Run sends its CallKey

func (Charge) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("payments.charge: called outside a flow, so there is no key")
	}
	err := request(key, "payments: charged %d cents for order %s\n", o.Cents, o.ID)
	return "ch_" + o.ID, err
}
```

<!-- snippet: examples/quickstart/main.go#book -->
```go
// Book orders a courier.
type Book struct{}

func (Book) Name() string { return "courier.book" }
func (Book) Keyed() bool  { return true }

func (Book) Run(ctx context.Context, o Order) (string, error) {
	if *crash {
		fmt.Fprintln(out, "courier: the power goes out")
		os.Exit(1)
	}
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("courier.book: called outside a flow, so there is no key")
	}
	err := request(key, "courier: booked for order %s\n", o.ID)
	return "label_" + o.ID, err
}
```

## 1. A plain job

[`workflow.Define`](https://pkg.go.dev/github.com/ubgo/workflow#Define) gives a Go function a name and binds its input and output types. This function calls one service directly.

<!-- snippet: examples/quickstart/main.go#job -->
```go
var ChargeJob = workflow.Define("charge-job", func(ctx workflow.Ctx, o Order) (string, error) {
	return Charge{}.Run(ctx, o)
})
```

[`workflow.RunInline`](https://pkg.go.dev/github.com/ubgo/workflow#RunInline) runs it here, in this process, and returns its typed result.

<!-- snippet: examples/quickstart/main.go#run-job -->
```go
charge, err := workflow.RunInline(ctx, ChargeJob, Order{ID: "42", Cents: 1900})
if err != nil {
	return err
}
fmt.Fprintln(w, "charged:", charge)
```

<!-- snippet: examples/quickstart/testdata/job.txt -->
```text
payments: charged 1900 cents for order 42
charged: ch_42
```

This is a plain background job. For one request, such as a charge or a mail, it is all you need.

Do not put the courier into it too. A plain job has one `CallKey`, so it is for one request, and it ends with one answer. If the courier says no after the charge, that no speaks for the whole job, as if nothing had been done. Run the job again, and the customer may pay twice. Two requests need two saved calls.

## 2. Two requests, two saved calls

Make each request with [`workflow.Do`](https://pkg.go.dev/github.com/ubgo/workflow#Do):

<!-- snippet: examples/quickstart/main.go#flow -->
```go
var Checkout = workflow.Define("checkout", func(ctx workflow.Ctx, o Order) (Shipment, error) {
	charge, err := workflow.Do(ctx, "charge", Charge{}, o)
	if err != nil {
		return Shipment{}, err
	}
	label, err := workflow.Do(ctx, "book", Book{}, o)
	return Shipment{Charge: charge, Label: label}, err
})
```

`Do` takes an id for the call (`"charge"`), the action, and its input. It runs the action, saves the result under the id, and returns it. If the function has to run again for the same order, `Do` finds the saved result and returns it without running the action.

Run it the same way:

<!-- snippet: examples/quickstart/main.go#run-flow -->
```go
shipment, err := workflow.RunInline(ctx, Checkout, Order{ID: "42", Cents: 1900})
```

<!-- snippet: examples/quickstart/testdata/flow.txt -->
```text
payments: charged 1900 cents for order 42
courier: booked for order 42
shipped: {Charge:ch_42 Label:label_42}
```

Each `Do` has a key and an answer of its own. But `RunInline` keeps the saved results in memory, and they are gone when it returns. The results need a place that outlives the program.

## 3. Kept in files

Two options do that. [`workflow.Store`](https://pkg.go.dev/github.com/ubgo/workflow#Store) with a [`filestore`](https://pkg.go.dev/github.com/ubgo/workflow/filestore) keeps every saved call in a folder. [`workflow.RunIDOf`](https://pkg.go.dev/github.com/ubgo/workflow#RunIDOf) names the run, so a later process can find it.

<!-- snippet: examples/quickstart/main.go#run-files -->
```go
store := filestore.Dir(filepath.Join(os.TempDir(), "quickstart-runs"))
shipment, err := workflow.RunInline(ctx, Checkout, Order{ID: "42", Cents: 1900},
	workflow.Store(store),
	workflow.RunIDOf("order-42"))
```

The flow did not change. Only the place it runs in did.

Now kill it in the middle. With `-crash`, the courier step ends the process with `os.Exit(1)`, as a crash would: nothing after that line runs. If you ran the whole program before, `order-42` is already done: first remove the folder `quickstart-runs` from your system's temporary folder.

```sh
go run ./examples/quickstart -crash files
```

<!-- snippet: examples/quickstart/testdata/crash.txt -->
```text
payments: charged 1900 cents for order 42
courier: the power goes out
```

The card is charged, there is no label, and the process is dead. Start the program again, without the crash:

```sh
go run ./examples/quickstart files
```

<!-- snippet: examples/quickstart/testdata/continue.txt -->
```text
courier: booked for order 42
shipped: {Charge:ch_42 Label:label_42}
```

There is no second charge. The new process found the run `order-42`, ran the function from the top, got the saved charge `ch_42` back from the first `Do`, and went on to the courier. This is the point of the library: you write a plain Go function, and a process that dies in the middle costs you at most the step it was in.

Run the same command a third time. The run is done, so you get its saved result, and no service is called:

<!-- snippet: examples/quickstart/testdata/again.txt -->
```text
shipped: {Charge:ch_42 Label:label_42}
```

To play it again from the start, remove the folder `quickstart-runs` in your system's temporary folder, or change the run id. That is a new run, and its calls send new keys: with a real provider the card would be charged again.

## What was saved

The folder holds one sub-folder per run, with JSON files: the input, the result of each call, and the state of the run. Inputs and results are written in base64 inside them. That is not encryption. When the function runs again, the library matches each `Do` with the saved one by its id, its place and its input. That works only when the function makes the same calls again, so a flow decides on its input and on the results of its calls, and never on the clock or a random number. [Determinism](../concepts/determinism.md) explains that rule.

## Pitfalls

- **The call that was running runs again.** The process died inside the courier step, so nobody knows if the courier got the booking, and the step ran a second time. That is why `Book` sends its [`CallKey`](https://pkg.go.dev/github.com/ubgo/workflow#CallKey) as the idempotency key. It is the same on every try, so the provider can drop the repeat. See [Flows and calls](../concepts/flows-and-calls.md).
- **A failed run is not a killed run.** When `Do` returns an error and your function returns it too, the run is saved as failed. Running it again with the same id returns the same error and does not call the courier. That is on purpose: a saved failure is an answer. Add a [`workflow.Retry`](https://pkg.go.dev/github.com/ubgo/workflow#Retry) policy for errors that pass by themselves, or run the call again yourself, as [Recovery](../concepts/recovery.md) shows.
- **The same id with another input is refused.** `order-42` with a corrected amount returns [`ErrKeyConflict`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables). A run keeps the input it started with, so a corrected order needs a run id of its own.
- **Without `RunIDOf` nothing goes on.** Each `RunInline` is then a new run with a new id, even in the same folder.
- **A plain job with a file store runs whole again after a kill.** It has no saved call inside, so its request is made again. It sends the job's one key again, so only a provider that takes keys can drop the repeat.

## Next

- [Your first flow](first-flow.md): the words flow, call, action, run, signal and store, and the nine saved calls.
- [Testing flows](testing.md): run a flow of two weeks in a test of a millisecond.
- [Running inline](../concepts/inline.md): more about `RunInline` and files, for scripts and command line tools.
- [Workers and storage](workers.md): many runs, shared by several processes on a database.
