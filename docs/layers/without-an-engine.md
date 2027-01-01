# Without an engine

Alice and Bob try a product. On the first day each gets a welcome mail, and a week later a question: do you like it? The company is small. It has one machine and a cron entry that calls a little program every morning. A database and a worker that never sleeps would be too much for two mails.

The same flow runs there. [`RunInline`](https://pkg.go.dev/github.com/ubgo/workflow#RunInline) runs it in your process, and a [`Store`](https://pkg.go.dev/github.com/ubgo/workflow/filestore#Store) keeps what was done in a folder. This page builds such a tool. [Run flows in one process](../concepts/inline.md) explains `RunInline` itself: names, rehearsals, and questions at the prompt.

## The flow

<!-- snippet: examples/without-an-engine/main.go#flow -->
```go
// Trial is a customer who tries the product.
type Trial struct {
	Name string `json:"name"`
}

// Remind writes on the first day, and again a week later.
func Remind(mail workflow.Action[string, string]) workflow.Flow[Trial, string] {
	return workflow.Define("trial.remind", func(ctx workflow.Ctx, t Trial) (string, error) {
		if _, err := workflow.Do(ctx, "welcome", mail, "welcome, "+t.Name); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "week", 7*24*time.Hour); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ask", mail, t.Name+", do you like it?")
	})
}
```

Nothing in it knows about the folder. The mail is an action given from outside, so the tool passes a real one and a test passes another.

## Start a run and let go

<!-- snippet: examples/without-an-engine/main.go#start -->
```go
// start begins the run of one customer. Asked twice, it goes on with the first.
func (t tool) start(ctx context.Context, c Trial) error {
	_, err := t.run(ctx, workflow.RunID("trial-"+c.Name), c)
	return err
}

func (t tool) run(ctx context.Context, id workflow.RunID, c Trial) (string, error) {
	out, err := workflow.RunInline(ctx, t.flow, c, workflow.Store(journal.WithCodec(t.store, t.codec)), workflow.RunIDOf(id), workflow.Clock(t.clk))
	if errors.Is(err, workflow.ErrWaiting) {
		return "", nil // it is saved, and goes on another day
	}
	return out, err
}
```

Three options do the work:

- [`Store`](https://pkg.go.dev/github.com/ubgo/workflow#Store) keeps each finished call. Without it, `RunInline` would hold the process for a week.
- [`RunIDOf`](https://pkg.go.dev/github.com/ubgo/workflow#RunIDOf) names the run. Asked again for the same customer, the tool goes on with the first run and does not write a second welcome.
- [`Clock`](https://pkg.go.dev/github.com/ubgo/workflow#Clock) is there for the example only. Leave it out, and the real clock is used.

At the `Sleep` the run is saved and `RunInline` returns `ErrWaiting`. That is not a failure. The program may end now.

## Wake what is due

Nothing in a folder can wake a run by itself. No process is there that watches the clock. So the tool has a second command, and cron calls it:

<!-- snippet: examples/without-an-engine/main.go#wake -->
```go
// wake goes on with every run whose time has come.
func (t tool) wake(ctx context.Context) error {
	ids, err := t.store.Runs(ctx)
	var damaged *filestore.DamagedError
	if errors.As(err, &damaged) {
		fmt.Fprintln(t.out, "  cannot read:", damaged.Folders)
	} else if err != nil {
		return err
	}
	var errs []error
	for _, id := range ids {
		v, err := t.store.View(ctx, id)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if v.Flow != t.flow.Name() || v.Parent != nil || v.Status.Stopped() || v.DueAt.After(t.clk.Now()) {
			continue // a child goes on with its parent; the others are not ours, over, or not due
		}
		var c Trial
		whose := journal.CodecInfo{Run: v.Run, RunKey: v.Key, Flow: v.Flow, Labels: v.Labels, Payload: journal.PayloadInput}
		if err := t.codec.Unmarshal(ctx, whose, v.StartInput, &c); err != nil {
			errs = append(errs, err)
			continue
		}
		_, err = t.run(ctx, id, c)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
```

It asks the store for all runs, looks at each, and goes on with those whose time has come. Four lines need a word:

- **`v.Flow`** leaves out runs of other flows. The folder also has those of [`undo`](../libraries/undo.md), if you use it.
- **`v.Parent != nil`** leaves child runs out. A child goes on when its parent does.
- **`v.Status.Stopped()`** leaves out what is over, and also what has failed. A failed run waits for a person.
- **`v.StartInput`** is the input the run was started with. `RunInline` wants it again, and refuses another one. The bytes are as the codec wrote them, here as plain JSON, so the same codec opens them. An encrypting one also asks whose they are.

A folder can be damaged, by a full disk or by a person with an editor. `Runs` then still returns the good ones, together with a [`DamagedError`](https://pkg.go.dev/github.com/ubgo/workflow/filestore#DamagedError) that names the others. The tool says so and goes on.

## See what is there

<!-- snippet: examples/without-an-engine/main.go#list -->
```go
func (t tool) list(ctx context.Context) error {
	ids, err := t.store.Runs(ctx)
	if damaged := (*filestore.DamagedError)(nil); err != nil && !errors.As(err, &damaged) {
		return err
	}
	errs := []error{err} // a run that cannot be read hides no other
	for _, id := range ids {
		v, err := t.store.View(ctx, id)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		fmt.Fprintf(t.out, "  %s is %s", id, v.Status)
		if v.Status == workflow.StatusWaiting {
			fmt.Fprint(t.out, " until ", v.DueAt.Format(time.DateOnly))
		}
		fmt.Fprintln(t.out)
	}
	return errors.Join(errs...)
}
```

Two weeks with this tool:

<!-- snippet: examples/without-an-engine/output.txt#days -->
```text
2027-03-01: start alice
  mail: welcome, alice
2027-03-03: start bob
  mail: welcome, bob
2027-03-08: wake, then list
  mail: alice, do you like it?
  trial-alice is done
  trial-bob is waiting until 2027-03-10
2027-03-13: wake, then list
  mail: bob, do you like it?
  trial-alice is done
  trial-bob is done
```

Alice's question was due on March 8. Bob's was due on March 10, and went out on the 13th, when the tool was called again. A run goes on late, never early.

Nobody was asked twice. If the machine loses power between Alice's mail and Bob's, the next call finds Alice's run done, and does only Bob's.

## What is in the folder

Each run has a folder of its own, with one file for each thing it saved. They are JSON, so any tool can read them. Inputs and results are in base64 inside them. Keep these things in mind:

- **The inputs and results are not encrypted.** Base64 hides nothing. The store makes them readable for your user only. To encrypt them, give the tool [`codec.Encrypted`](https://pkg.go.dev/github.com/ubgo/workflow/codec#Encrypted) in place of `codec.JSON()`: `run` hands it to the store with [`WithCodec`](https://pkg.go.dev/github.com/ubgo/workflow/journal#WithCodec), and `wake` opens the inputs with it. See [Secrets](../concepts/secrets.md#encrypt-the-payloads). Runs from before the change were written as JSON, and `v.StartCodec` says so: open those with `codec.JSON()`.
- **They stay.** There is no retention here. Delete the folder of a run that is done when you no longer need it. When you do, its name is free again, and a start with that name does all the work again, under new keys that no provider has seen.
- **Never edit one.** To run something again, reset the run, see below.

## When a run failed

The mail server was down for the whole morning, and Bob's run is failed. Another `wake` leaves it alone, and `RunInline` with its name returns the saved error without a new try. After the repair, give `RunInline` one more option, [`workflow.ResetFrom("ask#0")`](https://pkg.go.dev/github.com/ubgo/workflow#ResetFrom). It keeps the calls before that one and makes the mail again.

A good tool prints this as a command to type. [Run flows in one process](../concepts/inline.md#what-comes-back) has one that does, and [Recovering a failed run](../concepts/recovery.md) says which call to choose.

## What you give up

| | With an engine | Here |
|---|---|---|
| Who wakes a run | a worker, when it is due | you, when you call the tool |
| Children | side by side, on any worker | one after another, in this process |
| Schedules | the worker fires them | cron does |
| Limits and queues | yes | no |
| Who may work on one run | the worker with the lease | the process that locked the folder |
| Machines | many, with Postgres | one |
| Operating system | any | Unix: Linux, macOS |

Two processes may use one folder at the same time. They cannot work on the same run: the second gets an error at once.

## Grow out of it

One day two hundred customers try the product, and a mail that is a day late is a problem. Then make an engine on SQLite, register the same `Remind`, and start new runs there. The flow does not change. The runs in the folder do not move, so call `wake` until they are done.

You can also stay in between. [`*sqlstore.Store`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#Store) is a store for `RunInline` as well. A command that must not depend on a worker can keep its runs in your database.

## Pitfalls

- **A tool that is never called.** Nothing warns you. If the date matters, let something else notice when cron stops.
- **A new name each time.** With no `RunIDOf`, or with today's date in it, each call starts another run, and Alice gets a welcome every morning.
- **`clock.Fake` in a test.** `RunInline` moves a fake clock forward by itself at each wait, so the week is over at once. That is what most tests want. The example wants to stop at the wait, so it hides the fake clock in a type of its own.
- **A folder on a network disk.** The lock that keeps two processes apart may not work there.

## Next

- [Run flows in one process](../concepts/inline.md): everything `RunInline` takes and returns.
- [Workers and storage](../start/workers.md): the smallest program with an engine.
- [Backends](backends.md#small-a-store-for-runinline): keep runs somewhere else than in files.
