# Running inline

Bob releases version 1.4 of widgets from his laptop. His tool builds an image, asks "switch production?", and switches. He wants to rehearse it first. He may close the laptop at the question. And if the switch fails, he does not want to build again. For that he needs no server, no database and no worker. He needs [`workflow.RunInline`](https://pkg.go.dev/github.com/ubgo/workflow#RunInline) and a folder.

`RunInline` runs a flow in the calling process and returns its result. It fits a script, a CI job or a tool that ships as one binary. The tool of this page is [examples/inline](../../examples/inline/main.go).

## The flow

<!-- snippet: examples/inline/main.go#flow -->
```go
var Confirm = workflow.NewSignal[bool]("confirm")

func Release(build, swap Step) workflow.Flow[string, string] {
	return workflow.Define("release", func(ctx workflow.Ctx, version string) (string, error) {
		image, err := workflow.Do(ctx, "build", build, version)
		if err != nil {
			return "", err
		}
		if err := workflow.Event(ctx, "ask", "switch production to "+image+"?"); err != nil {
			return "", err
		}
		ok, err := workflow.Wait(ctx, "confirm", Confirm)
		if err != nil || !ok {
			return "kept the old version", err
		}
		_, err = workflow.Do(ctx, "switch", swap, version)
		return "production runs " + image, err
	}, workflow.Accepts(Confirm))
}
```

## The tool

The tool is a list of options and one call.

<!-- snippet: examples/inline/main.go#options -->
```go
opts := []workflow.InlineOption{workflow.Answers(prompt(in, t.out))}
if *rehearse {
	opts = append(opts, workflow.DryRun())
} else {
	opts = append(opts,
		workflow.Store(filestore.Dir(t.dir)),
		workflow.RunIDOf(workflow.RunID("release-"+version)))
}
if *from != "" {
	opts = append(opts, workflow.ResetFrom(*from))
}
result, err := workflow.RunInline(ctx, t.flow, version, opts...)
```

This is Bob's day with it. He rehearses, then starts the release and closes the terminal at the question. Later he says yes, and the switch fails. He repairs the load balancer and tries that step again.

<!-- snippet: examples/inline/testdata/output.txt -->
```text
$ release -n 1.4
build 1.4: would run
switch production to widgets:1.4? (yes/no) yes
switch 1.4: would run
production runs widgets:1.4
$ release 1.4
build 1.4: done
switch production to widgets:1.4? (yes/no)
no answer yet: run the same command again to go on
$ release 1.4
switch production to widgets:1.4? (yes/no) yes
switch#0: the load balancer does not answer
to try it again: release -from switch#0 1.4
$ release 1.4
switch#0: the load balancer does not answer
to try it again: release -from switch#0 1.4
$ release -from switch#0 1.4
switch 1.4: done
production runs widgets:1.4
$ release 1.4
production runs widgets:1.4
```

The image was built once. The rest of this page takes the options one by one.

## A name for the run

[`workflow.RunIDOf`](https://pkg.go.dev/github.com/ubgo/workflow#RunIDOf) names the run, and a second `RunInline` with the same id goes on with it. Take the id from what the work is about: `release-1.4`, `order-42`, `import-2026-03-01`. It may hold letters, digits, `/` and `._-:@+=`, and no spaces.

Work that repeats needs a new id each time, or the second `import` returns the first one's result. Put the period it is for in the id, and let the caller say which period: then the import that was killed on 1 March can go on after midnight, with `import 2026-03-01`.

What happens depends on the state of the saved run:

| The run is | `RunInline` with the same id |
|---|---|
| new | starts it |
| stopped by a kill, a crash or Ctrl-C | runs the function from the top; finished calls return their saved results, and the call that was running runs again |
| waiting | goes on if there is an answer or the time is over, else returns `ErrWaiting` again |
| done | returns the saved output and runs nothing |
| failed at a call | returns the same failure and does not run the call again |
| failed by the function's own error, after a saved call | runs the function again over what was saved |
| stopped as changed: the code made other calls than the saved ones | runs the function again, so it goes on once the code fits |

An id belongs to one input. The same id with another input is refused with [`ErrKeyConflict`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables). Without `RunIDOf` every `RunInline` is a new run.

**Inside an action it needs both an id and a store.** An action may be tried again, and then calls `RunInline` once more. Give the inner run the id of the work, such as `invoice-7`, *and* a `Store` that is still there at the next try, on every machine that may run it. With one of them missing each try is a new run with **new** keys, and a card that the first try charged is charged again. A call that failed for good in the inner run stays failed at the next try, so give the calls of the inner flow a `Retry` of their own. Inside a flow, [`Call`](children.md) does all of this for you.

## Files

[`workflow.Store`](https://pkg.go.dev/github.com/ubgo/workflow#Store) says where the run is kept, and [`filestore.Dir`](https://pkg.go.dev/github.com/ubgo/workflow/filestore#Dir) is a store in a folder. Without a store the run is in memory and gone when `RunInline` returns.

Each run gets a sub-folder named by its id. It holds the input, the result or error of every finished call, the answers, the state of the run and its output, as JSON files. The sub-folder is made when the run starts. Three things to know about it:

- **It is not encrypted.** Inputs and results are only written in base64, so whoever can read the folder can read them. [Secrets](secrets.md) says what must not go in there, and how to encrypt it.
- **One process runs a run at a time.** A second one with the same id gets an error that says the run is in use by another process. The system frees the lock when a process dies, so a kill leaves nothing to clean up. While a run waits for an answer it is free: two terminals can ask the same question. The first answer counts. A later one is not kept, neither for this question nor for the next one, and that terminal asks again if the run still has a question.
- **Nothing is deleted for you.** To forget a finished run, remove its sub-folder while no program uses it, and with it those of its undo runs, if you [undid](../libraries/undo.md) it: their names begin with its id and `%2Fundo-`. One that you leave behind does no harm, it is never taken for the undo of a later run. The same id then begins a new run, and its calls send **new** keys: a charge is made a second time. So remove only what nobody will start again.

The file store needs the file locks of Linux, macOS or a BSD. On Windows, Solaris and AIX it returns an error at the first use.

## After a kill

A call is written to disk when it finishes, and the next one starts after that. If the process dies between two calls, nothing is lost. If it dies inside a call, the library cannot know whether the work was done, so the next `RunInline` runs that call again. The key from [`workflow.CallKey`](https://pkg.go.dev/github.com/ubgo/workflow#CallKey) (`key, ok := workflow.CallKey(ctx)`, where `ok` is false outside a flow) is the same both times. Send it to a service that drops repeated requests, or write the action so that a second run does no harm, as a build does. The [quickstart](../start/quickstart.md) kills a program this way, for you to try.

Cancelling the `ctx` you gave to `RunInline` stops the run too, and it can go on later. `RunInline` waits for the call that is running. If that call still returns its result, the result is saved; if it returns an error, the call runs again next time. You get the error of the `ctx`. A store or a codec that does not answer then has ten seconds for each call, and is given up after that: the next `RunInline` goes on from what was saved, as after a crash.

## A rehearsal

[`workflow.DryRun`](https://pkg.go.dev/github.com/ubgo/workflow#DryRun) runs the flow without the effects of its calls. What the flow does outside a call is done for real. Each `Do` calls the action's own `DryRun` method:

<!-- snippet: examples/inline/main.go#step -->
```go
// Step is one action of the release. It can rehearse itself. It needs no
// workflow.CallKey: to build or to switch to a version twice does no harm.
type Step struct {
	name string
	out  io.Writer
	do   func() error
}

func (s Step) Name() string    { return s.name }
func (s Step) CanDryRun() bool { return true }

func (s Step) Run(ctx context.Context, version string) (string, error) {
	if s.do != nil {
		if err := s.do(); err != nil {
			return "", err
		}
	}
	fmt.Fprintf(s.out, "%s %s: done\n", s.name, version)
	return "widgets:" + version, nil
}

func (s Step) DryRun(ctx context.Context, version string) (string, error) {
	fmt.Fprintf(s.out, "%s %s: would run\n", s.name, version)
	return "widgets:" + version, nil
}
```

The flow gets the value that `DryRun` returns and goes on with it, so return something that looks real. An action with no such method that does not say it only reads fails the rehearsal with [`ErrNoDryRun`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables), and its work is not done. A small [`workflow.Run`](https://pkg.go.dev/github.com/ubgo/workflow#Run) that only reads joins in with the option [`workflow.ReadOnly`](https://pkg.go.dev/github.com/ubgo/workflow#ReadOnly).

A rehearsal sleeps for nothing and waits for nobody. At a wait for a signal it ends with `ErrWaiting`, whatever the `Timeout` of the wait is, unless [`workflow.Answers`](https://pkg.go.dev/github.com/ubgo/workflow#Answers) gives an answer. So answer each signal to rehearse what comes after it.

A rehearsal is always a run of its own. The real run never finds it. Leave the store out, as Bob's tool does: with a store, every rehearsal adds a sub-folder.

## A person at the prompt

When the flow waits for a signal, `RunInline` asks the function in [`workflow.Answers`](https://pkg.go.dev/github.com/ubgo/workflow#Answers). It gets a [`workflow.Waiting`](https://pkg.go.dev/github.com/ubgo/workflow#Waiting), with the name of the signal, the time limit, and in `Event` the last line the flow wrote with `workflow.Event`. That line is the question. It returns the signal's payload as JSON:

<!-- snippet: examples/inline/main.go#prompt -->
```go
// prompt asks the person at the terminal. No line to read means no answer now.
func prompt(in io.Reader, out io.Writer) func(context.Context, workflow.Waiting) ([]byte, error) {
	lines := bufio.NewScanner(in)
	return func(ctx context.Context, w workflow.Waiting) ([]byte, error) {
		fmt.Fprint(out, w.Event, " (yes/no) ")
		if !lines.Scan() {
			return nil, workflow.ErrWaiting
		}
		return json.Marshal(strings.TrimSpace(lines.Text()) == "yes")
	}
}
```

Return [`workflow.ErrWaiting`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables) for "no answer now". The run is then saved as waiting, and `RunInline` returns an error that matches `ErrWaiting`. An answer that does not fit the type of the signal is not saved: `RunInline` returns an error, and the person can run the command again. An answer that was taken is saved, and the question is not asked again. An answer that comes after the time limit is refused, and the function is asked anew about what the flow waits for now.

`RunInline` returns only when your function does. This one waits for a line, whatever happens to its `ctx`. If Ctrl-C cancels a `ctx` in your tool, watch `ctx.Done()` in the function as well.

## What comes back

A run that did not end well gives a [`*workflow.RunError`](https://pkg.go.dev/github.com/ubgo/workflow#RunError). It says where the run stands and which call failed. Bob's tool turns that into the next command to type:

<!-- snippet: examples/inline/main.go#errors -->
```go
var stopped *workflow.RunError
switch {
case errors.Is(err, workflow.ErrWaiting):
	fmt.Fprintln(t.out) // the question has no line end
	return errNoAnswer
case errors.As(err, &stopped) && stopped.FromCall():
	return fmt.Errorf("%w\nto try it again: release -from %s %s", err, stopped.Call, version)
case err != nil:
	return err
}
fmt.Fprintln(t.out, result)
```

The tool returns an error for a release that failed and for one that waits for its answer. So its exit code is not 0, and a script does not go on as if production had been switched. A missing answer has a code of its own, 3.

A failed call is a saved answer, so Bob's second try printed the same error and touched nothing. [`workflow.ResetFrom`](https://pkg.go.dev/github.com/ubgo/workflow#ResetFrom) runs the flow again from one of its calls and keeps what came before. It takes the call's full name: `switch#0` is the first call with the id `switch`. [Recovery](recovery.md) says when a reset is safe. For an error that passes by itself, such as a network that is down for a second, give the call a [`workflow.Retry`](https://pkg.go.dev/github.com/ubgo/workflow#Retry) policy. `RunInline` waits between the tries and goes on.

## What it does not do

- **Nothing wakes a waiting run.** With a store, a flow that reaches `Sleep(ctx, "pause", 24*time.Hour)` is saved, and `RunInline` returns `ErrWaiting`. Tomorrow nothing happens until somebody runs the command again. A cron entry can do that.
- **Without a store it sleeps in place.** The same sleep holds the goroutine for 24 hours, since there is nowhere to keep the run. A wait for a signal with no answer and no time limit returns `ErrWaiting` at once, and that run is lost.
- **There are no workers.** The flow runs here, and its children run one after another. Nothing is taken over by another machine, no schedule fires, and queues and limits have no effect.

When several processes must share the runs, the flow stays as it is and the host changes. [Workers and storage](../start/workers.md) shows it.

## Pitfalls

- **An id that changes on every start**, such as one with the minute in it, never finds the old run.
- **`ErrWaiting` is not a failure.** A script that treats every error as one reports an alarm for a run that only waits. Test for it first, as the tool does.
- **A plain job that failed stays failed.** It has no saved call to go on from, so the same id returns the same failure and runs nothing. Use `ResetFrom("~body")` to run it whole again.
- **A new version of your tool meets old runs.** A run that waits in the folder was made by the old code. [Versions](versions.md) explains what you may change.

## Next

- [Waiting](waiting.md): sleeps, signals and time limits.
- [Recovery](recovery.md): what a reset keeps and what it repeats.
- [Testing flows](../start/testing.md): `RunInline` with a fake clock.
