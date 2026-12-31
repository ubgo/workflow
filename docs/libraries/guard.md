# Guard

On Friday 300 refunds went out that nobody had asked for. Bob sees the runs, with their inputs and results. What he cannot see is which program started them. Was it the web shop, the support tool, or a script on somebody's laptop?

With the package [`guard`](https://pkg.go.dev/github.com/ubgo/workflow/lib/guard), a start that does not say where it comes from is refused. The name it gave is kept with the run.

## Say who starts

Each start can carry a **source**, a short name. No start option sets it. You set it in one place, in a function that the engine calls before every start, a [`StartInterceptor`](https://pkg.go.dev/github.com/ubgo/workflow#StartInterceptor):

<!-- snippet: examples/guard/main.go#source -->
```go
type sourceKey struct{}

// From says who starts the runs that are started with this ctx.
func From(ctx context.Context, source string) context.Context {
	return context.WithValue(ctx, sourceKey{}, source)
}

// sourceFromCtx writes it into each start.
func sourceFromCtx(
	ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error),
) (workflow.RunRef, error) {
	if s, ok := ctx.Value(sourceKey{}).(string); ok {
		req.Source = s
	}
	return next(ctx, req)
}
```

Here the name travels in the ctx. A web server puts it there once, for all its handlers. A command puts it there in `main`. The code that starts runs does not change.

## Refuse the rest

<!-- snippet: examples/guard/main.go#engine -->
```go
eng := engine.New(memory.New(),
	engine.InterceptStart(sourceFromCtx, guard.RequireSource("web", "support")))
```

The order matters. The first interceptor writes the source, and [`RequireSource`](https://pkg.go.dev/github.com/ubgo/workflow/lib/guard#RequireSource) after it reads it. Turned round, it would refuse every start.

<!-- snippet: examples/guard/main.go#starts -->
```go
_, err := refund.Start(From(ctx, "support"), eng, "order-1", workflow.Key("refund-order-1"), workflow.KeepKey()) // once for each order
fmt.Fprintln(w, "support:", err)

_, err = refund.Start(ctx, eng, "order-2")
fmt.Fprintln(w, "nobody:", err)

_, err = refund.Start(From(ctx, "suport"), eng, "order-3")
fmt.Fprintln(w, "a typo:", errors.Is(err, guard.ErrSource))
```

<!-- snippet: examples/guard/output.txt#starts -->
```text
support: <nil>
nobody: guard: start refused for its source: workflow: misuse: a start of "refund" has no source
a typo: true
```

The second start names nobody, and the third has a typing error. Neither made a run.

The error matches [`ErrSource`](https://pkg.go.dev/github.com/ubgo/workflow/lib/guard#ErrSource) and `workflow.ErrMisuse`. It is a mistake in the program, so do not retry it.

## Read it later

The source is a field of the run's row:

<!-- snippet: examples/guard/main.go#query -->
```go
page, err := eng.Query(ctx, backend.RunQuery{Flow: "refund"})
if err != nil {
	return err
}
for _, r := range page.Runs {
	fmt.Fprintln(w, "a run of", r.Flow, "started by", r.Source)
}
```

<!-- snippet: examples/guard/output.txt#query -->
```text
a run of refund started by support
```

On Friday this would have been one word instead of a search through six programs.

## What it does not check

Three kinds of starts pass, whatever you allow, because the library makes them:

- a child run, started with `Call` or `Spawn`,
- a run started by a schedule,
- a run that an action starts without a key of its own.

They come from a run or a schedule that you have already let in. An action that starts a run **with** its own key is checked like everybody else, so give it a source.

A source is a name, not a proof. Any program with access to your database can write "web". The guard finds mistakes, such as a forgotten script or a wrong setting. To keep people out, use the rights of the database, and check who the person is before your program starts a run.

## A check of your own

`RequireSource` is a short function, and you can write another next to it. An interceptor sees the flow's name, the key and the source, and either calls `next` or returns an error. Ideas that fit:

- no refunds while the books are being closed,
- a key for every start of flows that move money,
- a label with the build number on each run.

It runs in the program that starts, before anything is saved. It is not called again when a run goes on, so it is no place for a rule that must hold later.

## Pitfalls

- **Every engine needs it.** The interceptor belongs to the engine in one process. A program that makes its engine without it starts what it likes. Make the engine in one shared function.
- **The [outbox](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore/outbox).** Its relay starts the run later, with the ctx you gave to `Relay.Start`, and not with that of the program that wrote the entry. Put a source into that ctx, such as `From(ctx, "outbox")`. Without one the guard refuses every entry, and the relay tries it again and again.
- **An empty name in the list.** `RequireSource("web", "")` does not allow starts without a source. It refuses every start, so that a missing setting is seen at once.
- **`RunInline` has no interceptor.** The person who runs the command is the source.

## Next

- [The engine](../layers/engine.md): its other settings.
- [Secrets](../concepts/secrets.md): what may be in an input, and what may not.
