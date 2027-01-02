# Testing flows

Alice signs up for a trial. She gets a welcome mail, and after 14 days her card is charged, unless she cancels first. This page tests the trial in milliseconds and adds a check to run before each deploy.

The flow and every test below are in [examples/testing](../../examples/testing/main_test.go).

## The flow under test

<!-- snippet: examples/testing/main.go#flow -->
```go
var ErrDeclined = errors.New("payments: the card was declined")

// Codes is how a flow recognises ErrDeclined after it was saved.
var Codes = workflow.NewErrorCodes().MustRegister("payments/declined", ErrDeclined)

var Cancel = workflow.NewSignal[string]("cancel")

func Trial(mail Service[Letter], charge Service[Bill]) workflow.Flow[Signup, string] {
	return workflow.Define("trial", func(ctx workflow.Ctx, s Signup) (string, error) {
		if _, err := workflow.Do(ctx, "mail", mail, Letter{s.Email, "welcome"}); err != nil {
			return "", err
		}
		_, err := workflow.Wait(ctx, "cancel", Cancel, workflow.Timeout(14*24*time.Hour))
		if err == nil {
			return "cancelled", nil
		}
		if !errors.Is(err, workflow.ErrTimeout) {
			return "", err
		}
		_, err = workflow.Do(ctx, "charge", charge, Bill{s.ID, 900})
		if workflow.IsPermanent(err) && errors.Is(err, ErrDeclined) {
			_, err := workflow.Do(ctx, "mail", mail, Letter{s.Email, "card-declined"})
			return "declined", err
		}
		return "active", err
	}, workflow.Accepts(Cancel))
}
```

`Service` is a small action whose work is a function, so a test can bring its own. It gives that function the [CallKey](../concepts/flows-and-calls.md#callkey-why-a-call-can-run-twice), and a real one sends it to the provider:

<!-- snippet: examples/testing/main.go#service -->
```go
// Service is an action whose work is a function, so a test brings its own.
type Service[In any] struct {
	name string
	do   func(ctx context.Context, key string, in In) (string, error)
}

func (s Service[In]) Name() string { return s.name }

// Run gives do the key to send to its provider.
func (s Service[In]) Run(ctx context.Context, in In) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New(s.name + ": called outside a flow, so there is no key")
	}
	return s.do(ctx, key, in)
}

// Keyed says that do sends the key.
func (s Service[In]) Keyed() bool { return true }
```

`Keyed` is a promise: the action sends its key to the provider. Without it, or a method `ReadOnly` or `NoEffect`, `workflowtest.Check` writes a line in the test's log, since a crash could repeat the effect. The test still passes.

These are the ones of the tests:

<!-- snippet: examples/testing/main_test.go#fakes -->
```go
// desk stands in for the mail and payment services and remembers what they did.
type desk struct {
	did     []string
	refuses error
}

func (d *desk) mail() Service[Letter] {
	return Service[Letter]{"mail.send", func(_ context.Context, _ string, l Letter) (string, error) {
		d.did = append(d.did, "mail "+l.Template)
		return "sent", nil
	}}
}

func (d *desk) trial() workflow.Flow[Signup, string] {
	charge := Service[Bill]{"payments.charge", func(_ context.Context, _ string, b Bill) (string, error) {
		d.did = append(d.did, fmt.Sprint("charge ", b.Cents))
		return "ch_" + b.Signup, d.refuses
	}}
	return Trial(d.mail(), charge)
}

var alice = Signup{ID: "7", Email: "alice@example.com"}
```

## Run it in a test

[`workflow.RunInline`](https://pkg.go.dev/github.com/ubgo/workflow#RunInline) runs the flow in the test's own process and returns its result.

The option [`workflow.Clock`](https://pkg.go.dev/github.com/ubgo/workflow#Clock) sets the clock that every sleep and time limit uses. Give it a [`clock.Fake`](https://pkg.go.dev/github.com/ubgo/workflow/clock#Fake), and the clock jumps forward each time the flow would wait.

<!-- snippet: examples/testing/main_test.go#inline -->
```go
func TestTrialIsChargedAfterTwoWeeks(t *testing.T) {
	d := &desk{}
	start := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	fake := clock.NewFake(start)

	state, err := workflow.RunInline(t.Context(), d.trial(), alice, workflow.Clock(fake))
	if err != nil {
		t.Fatal(err)
	}
	if state != "active" || fmt.Sprint(d.did) != "[mail welcome charge 900]" {
		t.Fatalf("%s, %v", state, d.did)
	}
	if waited := fake.Now().Sub(start); waited != 14*24*time.Hour {
		t.Fatalf("charged after %s", waited)
	}
}
```

The fake clock drives the library's timers only. An action that calls `time.Now` sees the real time, and the `Timeout` of a `Do` or a `Run` counts real time too.

With a worker and an engine on a fake clock, call [`eng.Idle`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Idle) before each jump. A jump of two days also ends the lease of a run that is just being worked on, as if its worker had died, and the run is then taken a second time.

Call `eng.Worker()` before the first `Idle`. With no worker made yet, `Idle` returns at once, though work is due. If your app makes its worker in a goroutine, let the test wait until it has. Otherwise the clock jumps before a schedule is saved, and its first tick never comes.

## Kill it in the middle

What if the program dies while it charges the card? Keep the run in a temporary folder, stop it inside the call, and start it again:

<!-- snippet: examples/testing/main_test.go#killed -->
```go
// The power fails while the card is charged. The next start must not send the
// welcome mail again, and must finish the charge.
func TestTrialSurvivesAKill(t *testing.T) {
	d, dir := &desk{}, t.TempDir()
	start := func(ctx context.Context, fl workflow.Flow[Signup, string]) (string, error) {
		return workflow.RunInline(ctx, fl, alice, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("trial-7"),
			workflow.Clock(clock.NewFake(time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC))))
	}

	ctx, cut := context.WithCancel(t.Context())
	dies := Service[Bill]{"payments.charge", func(ctx context.Context, _ string, _ Bill) (string, error) {
		cut()                // nobody will hear the answer of this call
		return "", ctx.Err() // so it returns no result
	}}
	if _, err := start(ctx, Trial(d.mail(), dies)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	state, err := start(t.Context(), d.trial())
	if err != nil || state != "active" || fmt.Sprint(d.did) != "[mail welcome charge 900]" {
		t.Fatalf("%s, %v, did %v", state, err, d.did)
	}
}
```

Cancelling the context stands in for the kill. It works only because the action then returns no result: a call that still returns its result is saved, also when the run is being stopped.

To test a real kill with a worker, start your test's own binary as a child process, let it die inside the action, and open the same file in the test. Give both the store option [`sqlstore.WithClock`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#WithClock) and the engine option [`engine.Clock`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Clock) with a fake clock. Then the test moves it past the lease of the dead worker instead of waiting 30 seconds. [examples/workers](../../examples/workers/main.go) does this, in `die`, `killed` and `takeover`.

## Check the flow, not only its result

A flow in production does not run once from top to bottom. It stops, and later its function runs again from the top over the saved calls. A mistake that shows only then passes a normal test. [`workflowtest.Check`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#Check) runs the flow to its end in memory, with a fake clock of its own. Then it runs the function ten more times over the saved results, without executing any action, and fails the test when the function does something else. That includes the calls it makes after a failure, such as refunds: check a flow on its failing path too.

<!-- snippet: examples/testing/main_test.go#check -->
```go
func TestTrial(t *testing.T) {
	check := func(name, want string, d *desk, opts ...workflowtest.CheckOption) {
		t.Run(name, func(t *testing.T) {
			state, err := workflowtest.Check(t, d.trial(), alice, append(opts, workflowtest.Errors(Codes))...)
			if err != nil || state != want {
				t.Fatalf("%s, %v, did %v", state, err, d.did)
			}
		})
	}
	check("nobody cancels", "active", &desk{})
	check("alice cancels", "cancelled", &desk{}, workflowtest.Answers(Cancel, "too expensive"))
	check("the card is declined", "declined", &desk{refuses: workflow.Permanent(ErrDeclined)})
}
```

Two options appear here:

- [`workflowtest.Answers`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#Answers) gives the values that arrive when the flow waits for a signal, one per wait. When there is none left, the wait runs into its time limit. A wait with no limit and no answer fails the test, and the message says to use `Answers`. For a path where one wait gets nothing and a later one does, see [below](#one-wait-without-an-answer).
- [`workflowtest.Errors`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#Errors) passes the table of error codes. The error of a failed call is saved too, and what comes back is not the same Go value. With a code in the table, `errors.Is(err, ErrDeclined)` is true when the failure is live and when it is read back. In production, give your host the same table.

### One wait without an answer

Nobody reacts to the first question, and somebody to the second. `workflowtest.Answers` cannot say that, because it gives its values to the first waits. [`workflow.Answers`](https://pkg.go.dev/github.com/ubgo/workflow#Answers) can: it is asked at each wait. Return `ErrWaiting` for the one that gets nothing, and the test's clock moves on to its time limit. [`workflowtest.With`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#With) passes it on. This tests the monthly report of [Waiting](../concepts/waiting.md#early-signals-late-signals):

<!-- snippet: examples/waiting/main_test.go#late -->
```go
// Nobody sends the figures of January, and those of February come.
func TestTheFirstMonthIsMissing(t *testing.T) {
	figures := workflow.Answers(func(_ context.Context, asked workflow.Waiting) ([]byte, error) {
		if asked.Key == "figures#0" {
			return nil, workflow.ErrWaiting // no answer: this wait runs into its time limit
		}
		return json.Marshal(200)
	})
	out, err := workflowtest.Check(t, Report, []string{"jan", "feb"}, workflowtest.With(figures))
	if err != nil || out != "jan: missing. feb: 200. " {
		t.Fatalf("%q, %v", out, err)
	}
}
```

### What it finds

This flow writes to three customers, and it has a mistake:

<!-- snippet: examples/testing/main.go#mistake -->
```go
// Remind writes to everybody. The order of a map changes from one pass to the
// next, and the order of the calls with it.
func Remind(mail Service[Letter]) workflow.Flow[string, int] {
	return workflow.Define("remind", func(ctx workflow.Ctx, day string) (int, error) {
		customers := map[string]string{
			"alice": "alice@example.com",
			"bob":   "bob@example.com",
			"maria": "maria@example.com",
		}
		for _, email := range customers {
			if _, err := workflow.Do(ctx, "mail", mail, Letter{email, "reminder"}); err != nil {
				return 0, err
			}
		}
		return len(customers), nil
	})
}
```

A `RunInline` test of it passes. `Check` says:

<!-- snippet: examples/testing/testdata/check.txt -->
```text
workflowtest: the flow does not repeat its own calls: workflow: the code no longer matches this run's history: mail#0 was saved with another input (fields to) (the history must match the code exactly: raise the flow's Version and keep the old body for waiting runs)
```

`mail#0` is the first call with the id `mail`. Go changes the order of a map from one `range` to the next, so the second time the first mail went to somebody else. Sort the names first, or use a slice.

`Check` also fails the test when:

- the function decides on the clock, a random number or a variable its branches share, and that changed the calls or the output;
- a field is lost when a result or an input is saved, for example one that is not exported. Give a type of your own an `Equal` method when what it keeps inside need not come back, such as a cache;
- a saved call is made from a goroutine the flow did not start with `workflow.Go`;
- two calls with one id send an equal request that carries an idempotency key: put the item's id in the input, or say that you mean it with [`AllowEqual`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#AllowEqual);
- the flow ends and cancels children it started and never waited for.

### What it cannot find

`Check` is a help and not a proof.

- **Something that changes over days.** A feature flag read outside a call has one value for the whole test. In production it flips while Alice's run waits. Read it in a `workflow.Run`.
- **A path you did not run.** It checks the path that this input and these answers take. Write one `Check` per path, as above.
- **Chance.** Go often gives a small map the same order twice. `Check` misses the mistake above about once in 25 runs.

## The check before a deploy

Alice signed up on Monday. On Tuesday you deploy a new version of the flow. In two weeks her run goes on, over calls that the old code saved. If the new code makes other calls, the library does not guess: it stops the run as changed. To know that before the deploy, keep the histories of the released flow in the repository, and replay them against the new code. [`workflowtest.SaveHistory`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#SaveHistory) writes the history of a `Check` as a JSON file:

<!-- snippet: examples/testing/main_test.go#save -->
```go
var update = flag.Bool("update", false, "save a history of every path of the flow")

func TestSaveHistories(t *testing.T) {
	if !*update {
		t.Skip("run with -update for each release")
	}
	save := workflowtest.SaveHistory("testdata/histories")
	workflowtest.Check(t, (&desk{}).trial(), alice, workflowtest.Errors(Codes), save)
	workflowtest.Check(t, (&desk{}).trial(), alice, workflowtest.Errors(Codes), save, workflowtest.Answers(Cancel, "too expensive"))
}
```

Run it once for a release, and commit the files:

```sh
go test -run TestSaveHistories . -update
```

There is one file for each input and path. A file that is there is never replaced, so new code cannot overwrite what the released code did. The flag keeps code that is not released from adding files of its own. If you changed a version before its release, delete its files and save them anew. Then the gate is one line, and it runs with your other tests. `flows` is every flow you deploy:

<!-- snippet: examples/testing/main_test.go#gate -->
```go
func TestReplayGate(t *testing.T) {
	flows := []workflow.Definition{(&desk{}).trial()}
	workflowtest.ReplayDir(t, "testdata/histories", flows, workflowtest.Errors(Codes))
}
```

[`ReplayDir`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#ReplayDir) runs no action. Say somebody changes the template of the first mail from `welcome` to `hello`. All tests of the new code pass, and the gate says:

<!-- snippet: examples/testing/testdata/gate.txt -->
```text
replay gate: trial v1: the history of check: workflow: the code no longer matches this run's history: mail#0 was saved with another input (fields template) (the history must match the code exactly: raise the flow's Version and keep the old body for waiting runs)
```

Runs of real customers find what your tests forgot. [`history.WriteLive`](https://pkg.go.dev/github.com/ubgo/workflow/engine/history#WriteLive) saves some of them from the store, of each version:

<!-- snippet: examples/operator-tool/main.go#save -->
```go
// save writes histories of the runs in the store to dir, for the replay check.
func save(ctx context.Context, eng *engine.Engine, dir string) (int, error) {
	return history.WriteLive(ctx, eng.Backend(), dir, Flows())
}
```

Give it the very slice you give `Register`, with every version, and give `ReplayDir` the same. A short list checks less without a word: a version that is missing here, and has no live run, is left out, and the gate cannot say so. The files hold the data of your customers, so think before you commit them. New files can be read only by the user who ran this.

[Versions](../concepts/versions.md) shows how to make such a change with both bodies side by side. Do not make the gate green by saving the histories again: the old files stand for runs that are still waiting. An empty folder fails the gate as well.

The gate does not see what a run did before its last reset. When the run gave money back then, it has to make that refund again. Code that no longer makes it passes the gate, and stops the run as changed in production.

## Does the host have what the flow needs?

[`workflowtest.Requires`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#Requires) fails a test when a flow or a schedule needs something your production host does not have, such as a schedule on a host that fires none. Give it what your engine says of itself:

<!-- snippet: examples/testing/main_test.go#requires -->
```go
func TestTheHostHasWhatTheTrialNeeds(t *testing.T) {
	eng := engine.New(memory.New()) // make it as in production
	trial := (&desk{}).trial()
	nightly := workflow.Schedule(trial, "nightly", cron.Spec{Expr: "30 2 * * *"}, alice)
	workflowtest.Requires(t, eng.Features(), trial, nightly)
}
```

## workflowvet

`workflowvet` reads your source and reports what the compiler accepts and a flow should not do. Run it like `go vet`:

```sh
go run github.com/ubgo/workflow/workflowvet/cmd/workflowvet@v0.3 ./...
```

For the reminder flow above it prints, after the path of the file:

<!-- snippet: examples/testing/testdata/vet.txt -->
```text
main.go:97:3: advice: saved calls made while ranging over a map come in another order on the next pass: sort the keys first
```

It sees code that no test runs: a decision on the clock or an environment variable, a saved call in a raw goroutine, a message sent in a `defer`, a lock held across a saved call, an id made from a list index. These are advice, and the exit code stays 0.

Three things are errors, with exit code 1: a call input whose type belongs to another module, children that nobody waits for and that are not detached, and a saved type that changed in a way that old data would be misread. For the last one it compares your types with `workflow.types.json`, a snapshot you write with `-types-update` at a release and commit.

It misses things too: it does not follow a map whose keys you collected into a slice and forgot to sort. [workflowvet](workflowvet.md) is its own page. Use both. `workflowvet` covers the paths without a test, and `Check` covers what only a run can show.

## Pitfalls

- **A plain job is not run again by `Check`.** With no saved call inside, its work is in its body.
- **`RunInline` without a fake clock waits for real.**
- **`RunInline` needs the error table as well**, with [`workflow.WithErrors`](https://pkg.go.dev/github.com/ubgo/workflow#WithErrors). Without it, `errors.Is` on a failed call is false for your own errors.
- **Histories hold inputs and results.** Save them from tests with made-up people, never with a customer's data.

## Next

- [Determinism](../concepts/determinism.md): the rule behind `Check` and the gate.
- [Versions](../concepts/versions.md): changing a flow while runs wait in it.
- [Errors and retries](../concepts/errors-and-retries.md): codes, permanent errors and policies.
