# Moving from v0.2

Maria runs a small shop. Her app has three v0.2 workflows: one mails a new customer, one charges an order and ships it, one pays money back after somebody at the desk said yes. In one afternoon she turns all three into flows, and a test shows that the new app does what the old one did. The release waits for a quiet hour and follows the plan further down.

This page shows her changes, the names, and what behaves differently although it looks the same. The app is in [examples/moving-from-v0.2](../../examples/moving-from-v0.2/main.go), and the app before the move is in its folder [testdata/v02](../../examples/moving-from-v0.2/testdata/v02/main.go).

## One app, one release

Both versions have the same module path, `github.com/ubgo/workflow`. Go builds one version of a module into a program, so a program holds v0.2 or v0.3, never both. Two things follow:

- **An app moves all its workflows in one release.** Not the mail job this week and the refund next month.
- **Runs that have started are not copied.** v0.3 does not read them. The old binary finishes them.

So the work has two parts: change the code, on a branch and with no hurry, and then change over, once.

## A job

This is the welcome mail in v0.2, a workflow with one step:

<!-- snippet: examples/moving-from-v0.2/testdata/v02/main.go#job -->
```go
func Welcome(s *Shop) workflow.Workflow {
	return workflow.Workflow{
		Name:  "welcome",
		Retry: workflow.RetryPolicy{Max: 2, Backoff: workflow.Backoff{Initial: time.Minute}},
		Steps: []workflow.Step{{
			Name: "send",
			Run: workflow.Define(func(ctx context.Context, c Customer) (string, error) {
				return s.Mail(ctx, c.Email, "welcome")
			}),
		}},
	}
}
```

And this is v0.3:

<!-- snippet: examples/moving-from-v0.2/main.go#job -->
```go
var errNoKey = errors.New("called outside a flow, so there is no key")

func Welcome(s *Shop) workflow.Flow[Customer, string] {
	return workflow.Define("welcome", func(ctx workflow.Ctx, c Customer) (string, error) {
		key, ok := workflow.CallKey(ctx) // the job's one key
		if !ok {
			return "", errNoKey
		}
		return s.Mail(ctx, key, c.Email, "welcome")
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3, Initial: time.Minute, Max: time.Minute}))
}
```

The body of the step is the body of the flow. The mail now gets the job's `CallKey`. [`Define`](https://pkg.go.dev/github.com/ubgo/workflow#Define) now takes the name, and the first parameter is a [`workflow.Ctx`](https://pkg.go.dev/github.com/ubgo/workflow#Ctx), which still passes for a `context.Context`. Input and output are typed, so there are no payload bytes to encode.

One key is for one request: a second mail under it counts as a repeat and is never sent. Make each of two requests a `Do`, as in the next section.

Look at the policy. `Max: 2` counted the retries after the first try; `Attempts: 3` counts all tries. And because this flow makes no saved call, its policy is a [`JobRetry`](https://pkg.go.dev/github.com/ubgo/workflow#JobRetry).

## Two steps

The order is charged and then shipped. In v0.2 the steps are a list, and each gets the output of the one before:

<!-- snippet: examples/moving-from-v0.2/testdata/v02/main.go#steps -->
```go
type Order struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

// Paid is the output of the step charge, and so the input of ship.
type Paid struct {
	Order  string `json:"order"`
	Charge string `json:"charge"`
}

func Checkout(s *Shop) workflow.Workflow {
	return workflow.Workflow{
		Name:  "checkout",
		Retry: workflow.RetryPolicy{Max: 2, Backoff: workflow.Backoff{Initial: time.Minute}},
		Steps: []workflow.Step{
			{Name: "charge", Run: workflow.Define(func(ctx context.Context, o Order) (Paid, error) {
				info, _ := workflow.StepInfoFrom(ctx)
				id, err := s.Charge(ctx, info.RunID.String()+"/charge", o.Cents)
				return Paid{Order: o.ID, Charge: id}, err
			})},
			{Name: "ship", After: []string{"charge"}, Run: workflow.Define(func(ctx context.Context, p Paid) (string, error) {
				return s.Ship(ctx, p.Order, p.Charge)
			})},
		},
	}
}
```

In v0.3 the steps are lines of one function:

<!-- snippet: examples/moving-from-v0.2/main.go#steps -->
```go
type Order struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

type Paid struct {
	Order  string `json:"order"`
	Charge string `json:"charge"`
}

func Checkout(s *Shop) workflow.Flow[Order, string] {
	charge := Step[Order, string]{name: "shop.charge", keyed: true, run: func(ctx context.Context, o Order) (string, error) {
		key, ok := workflow.CallKey(ctx)
		if !ok {
			return "", errNoKey
		}
		return s.Charge(ctx, key, o.Cents)
	}}
	ship := Step[Paid, string]{name: "shop.ship", keyed: true, run: func(ctx context.Context, p Paid) (string, error) {
		key, ok := workflow.CallKey(ctx)
		if !ok {
			return "", errNoKey
		}
		return s.Ship(ctx, key, p.Order, p.Charge)
	}}
	return workflow.Define("checkout", func(ctx workflow.Ctx, o Order) (string, error) {
		id, err := workflow.Do(ctx, "charge", charge, o)
		if err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, Paid{Order: o.ID, Charge: id})
	}, workflow.Retry(workflow.RetryPolicy{Attempts: 3, Initial: time.Minute, Max: time.Minute}))
}
```

Each step function became an action, and each step a [`Do`](https://pkg.go.dev/github.com/ubgo/workflow#Do). The old step functions fit, with a small type around them that gives them a name:

<!-- snippet: examples/moving-from-v0.2/main.go#step -->
```go
// Step makes an action of a step function written for v0.2.
type Step[In, Out any] struct {
	name  string
	keyed bool // run sends workflow.CallKey to its provider
	run   func(ctx context.Context, in In) (Out, error)
}

func (s Step[In, Out]) Name() string                                { return s.name }
func (s Step[In, Out]) Keyed() bool                                 { return s.keyed }
func (s Step[In, Out]) Run(ctx context.Context, in In) (Out, error) { return s.run(ctx, in) }
```

`After` is now the order of the lines. Two things got simpler: `ship` can use every variable above it, not only the output of `charge`, and the idempotency key for the bank and the courier comes from [`CallKey`](https://pkg.go.dev/github.com/ubgo/workflow#CallKey). If the courier is busy, only `ship` is tried again, as before. [`Retry`](https://pkg.go.dev/github.com/ubgo/workflow#Retry) on `Define` is the default for every call of the flow.

Steps with no `After` ran at the same time in v0.2. Lines run one after another. Where the time matters, use [`workflow.Go`](https://pkg.go.dev/github.com/ubgo/workflow#Go), see [Determinism](../concepts/determinism.md#work-side-by-side).

## A step that waits

A refund needs a yes from the desk within three days. In v0.2 a wait step takes an event whose key matches the run, and `OnFailure` runs when nobody answers:

<!-- snippet: examples/moving-from-v0.2/testdata/v02/main.go#wait -->
```go
type RefundRequest struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

func Refund(s *Shop) workflow.Workflow {
	return workflow.Workflow{
		Name: "refund",
		Steps: []workflow.Step{
			{Name: "request", Run: workflow.Define(func(ctx context.Context, r RefundRequest) (RefundRequest, error) {
				return r, nil // only so that pay gets it
			})},
			{Name: "approval", Wait: &workflow.WaitSpec{
				Event:   "refund.decided",
				KeyFrom: workflow.KeyFunc(func(j workflow.Job) string { return j.Labels["refund"] }),
				Timeout: 72 * time.Hour,
			}},
			{Name: "pay", After: []string{"request", "approval"}, Run: workflow.Define(func(ctx context.Context, in struct {
				Request  RefundRequest `json:"request"`
				Approval Decision      `json:"approval"`
			}) (string, error) {
				if !in.Approval.Approved {
					return "refused by " + in.Approval.By, nil
				}
				info, _ := workflow.StepInfoFrom(ctx)
				return s.PayBack(ctx, info.RunID.String()+"/pay", in.Request.Cents)
			})},
		},
		OnFailure: workflow.Define(func(ctx context.Context, r RefundRequest) (string, error) {
			return s.Mail(ctx, "desk@example.com", "no refund for "+r.ID)
		}),
	}
}
```

In v0.3 the wait is a call that returns the answer, or an error when the time is over:

<!-- snippet: examples/moving-from-v0.2/main.go#wait -->
```go
type RefundRequest struct {
	ID    string `json:"id"`
	Cents int64  `json:"cents"`
}

type Decision struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

var Decided = workflow.NewSignal[Decision]("refund.decided")

func Refund(s *Shop) workflow.Flow[RefundRequest, string] {
	pay := Step[RefundRequest, string]{name: "shop.payback", keyed: true, run: func(ctx context.Context, r RefundRequest) (string, error) {
		key, ok := workflow.CallKey(ctx)
		if !ok {
			return "", errNoKey
		}
		return s.PayBack(ctx, key, r.Cents)
	}}
	tell := Step[string, string]{name: "shop.tell-desk", keyed: true, run: func(ctx context.Context, text string) (string, error) {
		key, ok := workflow.CallKey(ctx)
		if !ok {
			return "", errNoKey
		}
		return s.Mail(ctx, key, "desk@example.com", text)
	}}
	return workflow.Define("refund", func(ctx workflow.Ctx, r RefundRequest) (string, error) {
		d, err := workflow.Wait(ctx, "approval", Decided, workflow.Timeout(72*time.Hour))
		if errors.Is(err, workflow.ErrTimeout) {
			_, err := workflow.Do(ctx, "tell", tell, "no refund for "+r.ID)
			return "nobody answered", err
		}
		if err != nil {
			return "", err
		}
		if !d.Approved {
			return "refused by " + d.By, nil
		}
		return workflow.Do(ctx, "pay", pay, r)
	}, workflow.Accepts(Decided))
}
```

The step `request` is not needed any more, since `r` is still there after the wait. What `OnFailure` did stands where the error is known, as a call, so it is done once. It has every variable of the flow, while `OnFailure` got the input of whichever step had failed.

One thing changed for the people who look at the runs: the v0.2 run ended as failed after three days. This flow handles the silence and ends as done, with the result `nobody answered`. Return an error there if you want a failed run.

`OnFailure` caught the failure of any step. To keep one place for that, put the body into a function and handle its error once around it:

<!-- snippet: examples/moving-from-v0.2/main.go#handler -->
```go
// OrTell gives a flow's body what OnFailure was in v0.2: one place for the
// failure of any call in it. The run still ends as failed. The letter is a Run and
// not a Do: when the run is reset and fails once more with the same words, a Do
// would send its old key, and the desk would hear of it only the first time.
func OrTell[In any](s *Shop, body func(workflow.Ctx, In) (string, error)) func(workflow.Ctx, In) (string, error) {
	return func(ctx workflow.Ctx, in In) (string, error) {
		out, err := body(ctx, in)
		if err != nil {
			_, untold := workflow.Run(ctx, "tell", func(ctx context.Context) (string, error) {
				key, ok := workflow.CallKey(ctx)
				if !ok {
					return "", errNoKey
				}
				return s.Mail(ctx, key, "desk@example.com", "this went wrong: "+err.Error())
			})
			return "", errors.Join(err, untold)
		}
		return out, nil
	}
}
```

Use it as `workflow.Define("signup", OrTell(shop, signup), workflow.Retry(…))`. Three things to know:

- **A job with one step and `OnFailure` is no longer a plain job**, because telling the desk is a saved call. Put its work into a `Do` too, and replace `JobRetry` by `Retry`. Otherwise the work is tried once.
- **A cancelled run does not get here**, as in v0.2.
- **A run that is over its `Timeout` on `Define` does not get here either.** In v0.2, `OnTimeout` or `OnFailure` ran after a `RunTimeout`. If something must happen when the time is over, put a `Timeout` on each `Wait` and `Until` into the retry policies: those end as errors that you can handle.

## The same work, shown

Both programs run the four cases with a shop that is busy at first, and both print this (v0.2 ends the last run as failed, so there the program prints that line itself):

<!-- snippet: examples/moving-from-v0.2/testdata/output.txt -->
```text
welcome:
  mail is busy
  mail is busy
  mail to alice@example.com: welcome
  result sent
checkout:
  charge 900 cents
  courier is busy
  ship o-1, paid with ch_1
  result parcel-o-1
refund:
  pay back 900 cents
  result re_1
refund:
  mail to desk@example.com: no refund for r-2
  result nobody answered
```

Her tests now run each path through [`workflowtest.Check`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#Check). It also runs the function again over what was saved, and so finds the mistakes that a move can bring in. [Testing flows](../start/testing.md) explains it.

<!-- snippet: examples/moving-from-v0.2/main_test.go#check -->
```go
func TestFlows(t *testing.T) {
	order, refund := Order{"o-1", 900}, RefundRequest{"r-1", 900}
	yes := workflowtest.Answers(Decided, Decision{Approved: true, By: "maria"})
	no := workflowtest.Answers(Decided, Decision{By: "maria"})

	expect(t, "sent")(workflowtest.Check(t, Welcome(shop()), Customer{"alice@example.com"}))
	expect(t, "parcel-o-1")(workflowtest.Check(t, Checkout(shop()), order))
	expect(t, "re_1")(workflowtest.Check(t, Refund(shop()), refund, yes))
	expect(t, "refused by maria")(workflowtest.Check(t, Refund(shop()), refund, no))
	expect(t, "nobody answered")(workflowtest.Check(t, Refund(shop()), refund))
}
```

## Names

| v0.2 | v0.3 | What differs |
|---|---|---|
| `Workflow` with one step | `Define` | with no saved call in it, it is a plain job |
| `Workflow` with several steps and `After` | `Define` with a `Do` per step | the order of the lines is the order of the work |
| `Step.Wait`, `WaitSpec` | [`Wait`](https://pkg.go.dev/github.com/ubgo/workflow#Wait), [`NewSignal`](https://pkg.go.dev/github.com/ubgo/workflow#NewSignal), [`Accepts`](https://pkg.go.dev/github.com/ubgo/workflow#Accepts) | the answer has a type; a missed time limit is an error in your code |
| `Step.Sleep` | [`Sleep`](https://pkg.go.dev/github.com/ubgo/workflow#Sleep) | the same |
| `OnFailure` | `if err != nil` in the function | you write it where it is needed, or once [around the body](#a-step-that-waits) |
| `OnTimeout` | no direct replacement | see [A step that waits](#a-step-that-waits) |
| `Memo(ctx, name, fn)` | [`Run`](https://pkg.go.dev/github.com/ubgo/workflow#Run) | made in the flow, not inside an action; its final error is saved too |
| `DefineCheckpoint` | one `Do` per page | the saved pages are the checkpoint |
| `Spawn` | [`Spawn`](https://pkg.go.dev/github.com/ubgo/workflow#Spawn) with [`Detach`](https://pkg.go.dev/github.com/ubgo/workflow#Detach) | all children are runs of one flow; without `Detach` they are cancelled when the parent ends |
| `AwaitChild` | [`Call`](https://pkg.go.dev/github.com/ubgo/workflow#Call) | a failed child is an error you can handle |
| `AwaitChildren` | `Spawn`, then `Wait` on [`group.Done()`](https://pkg.go.dev/github.com/ubgo/workflow#Group.Done) | one `Spawn` for each flow. Failed children are counted and do not fail the parent: return an error yourself when `Failed` is not 0, see [Children](../concepts/children.md) |
| `RetryPolicy{Max, Backoff}` | [`RetryPolicy`](https://pkg.go.dev/github.com/ubgo/workflow#RetryPolicy) | `Attempts` is `Max` plus one; the delay always doubles |
| `Step.Retry` | [`Retry`](https://pkg.go.dev/github.com/ubgo/workflow#Retry) on the call | replaces the default of the flow |
| `NoRetryOn` | return `Permanent(err)` from the action | only when you know that nothing was done |
| `RetryAfter(err, d)` | [`RetryAfter(d, err)`](https://pkg.go.dev/github.com/ubgo/workflow#RetryAfter) | needs no `DelayFor` |
| `Permanent`, `IsPermanent` | [`Permanent`](https://pkg.go.dev/github.com/ubgo/workflow#Permanent), [`IsPermanent`](https://pkg.go.dev/github.com/ubgo/workflow#IsPermanent) | the same use; it also says that nothing was done |
| `Snooze` | [`Snooze`](https://pkg.go.dev/github.com/ubgo/workflow#Snooze) | at most 100 times for one call |
| `Step.Timeout` | [`Timeout`](https://pkg.go.dev/github.com/ubgo/workflow#Timeout) on the call | each try, as before. A plain job has no call: put its work into a `Do` if each try needs a limit |
| `Workflow.RunTimeout` | `Timeout` on `Define` | the run ends as cancelled, not as failed, and no code of the flow runs |
| `StepInfoFrom(ctx)` | [`Info`](https://pkg.go.dev/github.com/ubgo/workflow#Info) in the flow, `CallKey` in an action | see below for `Attempt` |
| `ReportProgress` | [`Progress`](https://pkg.go.dev/github.com/ubgo/workflow#Progress) | `workflow.Progress(ctx, value)` in the flow, with any value. Seen only when the run waits or ends |
| `client.Enqueue`, `EnqueueOf` | [`Start`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.Start) of the flow | typed input |
| `Job.IdempotencyKey`, `RunAt`, `Labels`, `Priority`, `Queue` | [`Key`](https://pkg.go.dev/github.com/ubgo/workflow#Key), [`At`](https://pkg.go.dev/github.com/ubgo/workflow#At), [`Labels`](https://pkg.go.dev/github.com/ubgo/workflow#Labels), [`Priority`](https://pkg.go.dev/github.com/ubgo/workflow#Priority), [`Queue`](https://pkg.go.dev/github.com/ubgo/workflow#Queue) | options of `Start` |
| `client.Signal` | [`Send`](https://pkg.go.dev/github.com/ubgo/workflow#Send) | goes to one run |
| `RunRef` with `client.Status` or `AwaitResultOf` | [`Handle`](https://pkg.go.dev/github.com/ubgo/workflow#Handle) with `Info` or `Result` | `Result` returns the flow's output type |
| `StatusScheduled`, `StatusSucceeded` | `StatusQueued` with a `NextAt`, `StatusDone` | in [`RunInfo`](https://pkg.go.dev/github.com/ubgo/workflow#RunInfo) |
| `Workflow.Cron`, `client.Schedule` | [`Schedule`](https://pkg.go.dev/github.com/ubgo/workflow#Schedule) | typed input; `OverlapSkip` is [`SkipIfRunning`](https://pkg.go.dev/github.com/ubgo/workflow#SkipIfRunning) |
| `Concurrency`, `ConcurrencyLimits` | [`LimitBy`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.LimitBy) of the flow | the key is made from the input |
| `HoldWhileRunning` | [`ReleaseWhileWaiting`](https://pkg.go.dev/github.com/ubgo/workflow#ReleaseWhileWaiting) | the same |
| `ConcurrencyDropNewest` | [`SkipWhenFull`](https://pkg.go.dev/github.com/ubgo/workflow#SkipWhenFull) | no run is made, and `Start` returns `ErrSkipped` |
| `Workflow.Version`, `MinVersion` | [`Version`](https://pkg.go.dev/github.com/ubgo/workflow#Version), [`UpgradeFrom`](https://pkg.go.dev/github.com/ubgo/workflow#UpgradeFrom) | the default is the other way round, see below |
| `RunInline`, `InlineEvents`, `InlineSleep` | [`RunInline`](https://pkg.go.dev/github.com/ubgo/workflow#RunInline), [`Answers`](https://pkg.go.dev/github.com/ubgo/workflow#Answers), [`Clock`](https://pkg.go.dev/github.com/ubgo/workflow#Clock) | returns the output |
| `Workflow.CronSeconds`, `Schedule.Seconds` | `@every 5s` | a schedule takes five fields, or a fixed step |
| `WithSource` | `Source` of [`StartRequest`](https://pkg.go.dev/github.com/ubgo/workflow#StartRequest) | set by a start interceptor |
| `RecordEvent` | [`Event`](https://pkg.go.dev/github.com/ubgo/workflow#Event) | a call in the flow |
| packages `clock` and `cron` | the same paths | the same code; the other parsers and `Hash` are in `x/cronext` |

`Start`, `Send`, limits and schedules work through a host, the part that runs flows on workers. See [Workers and storage](../start/workers.md).

## Drivers

| v0.2 driver | In v0.3 |
|---|---|
| memory | the package `memory` |
| `sqlstore` on SQLite or Postgres | `sqlstore`, with tables of its own beside the old ones |
| `sqlstore` on MySQL | none: `sqlstore` takes SQLite and Postgres. Stay on v0.2, or move to Postgres |
| `hatchet` | none. Move to `sqlstore` on a Postgres of your own: [Leaving Hatchet](leaving-hatchet.md) |
| `redis` | none yet. Stay on v0.2, or move to `sqlstore` |

## What v0.3 does not have

An app that needs one of these can stay on v0.2.

| v0.2 | What to do in v0.3 |
|---|---|
| Job chains, `Then` | call one flow after another with [`Call`](https://pkg.go.dev/github.com/ubgo/workflow#Call); a chain is just code |
| `ClosureJob`, `EnqueueClosure` | `Define` a flow, since a closure is gone after a restart; or `RunInline` for work inside one process |
| `DataStore`, `GetData`, `SetData` | a table of your own, read and written in a `Do` |
| `SignalWaiting` | `Send`. The signal is kept until a `Wait` takes it |
| `DefineObject`, `CallObject` | a flow with a `Key` that loops on `Wait`, with [`ContinueAsNew`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.ContinueAsNew) when it lives long |
| `dsl`: workflows and machines as JSON | Go code |
| `EnqueuePartitions` | one `Start` with a key per partition, or a `Spawn` |
| `Datasets`, `LineageStore` | start the flow where your app changes the data |
| `DisableStore`, `AutoDisable` | a flag of your own, read in a `Run` before the call |
| `ForceComplete`, `ForceFail` | cancel the run, or fix the cause and [continue it](../concepts/recovery.md) |
| `EditRun` on a delayed run | cancel it, and start it again with the right input |
| `Reschedule` on a delayed run | cancel it, and start it again with a new `At` |
| `InEnvironment`, `LocalCron`, `LimitRuns`, `OneShot` | make the schedule only where it is wanted; for one start at one time, `Start` with `At` |
| `schedexport` | the worker fires the schedules |
| `WorkerScaler`, `Balancer`, `Recycle` | a fixed number of slots per worker, and the restart rule of your process manager |
| `regional` | one store per region. Your code chooses which one gets the `Start` |
| `cutover` | [the order of a move](#the-order-of-a-move) |

The other packages:

| v0.2 package | In v0.3 |
|---|---|
| `admin`, `cli`, `otel`, `sentry`, `recorder`, `recorder/sqlrecorder` | rewritten for v0.3, under the same paths and with other names in them |
| `sqlstore/outbox`, `EnqueueTx` | `sqlstore/outbox`, and [`Tx`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Tx) of the engine |
| `middleware`: unique jobs | a `Key`, with `KeepKey` when it must hold after the end |
| `middleware`: encryption, big payloads | a [`Codec`](../concepts/secrets.md) |
| `middleware`: logging, recovery, timeout | built in: a panic in an action is an error, and `Timeout` is an option |
| `middleware.RequireSource`, `UpstreamLimit` | [`lib/guard`](https://pkg.go.dev/github.com/ubgo/workflow/lib/guard), [`lib/ratelimit`](https://pkg.go.dev/github.com/ubgo/workflow/lib/ratelimit) |
| `middleware`: debounce and the rest | none. Write it in your app, before `Start` |
| `batch` | a [`Spawn`](../concepts/children.md), a `Wait` for its end, and then plain code |
| `events`, `httprun`, `push` | none. An HTTP handler of your own calls `Start` or `Send`, and an action calls the endpoint |
| `failover`, `hybrid` | none. One store holds the runs |

Search for anything else on [pkg.go.dev](https://pkg.go.dev/github.com/ubgo/workflow) before you plan the move.

## It looks the same, but

**In your functions:**

- **The function runs again from its top.** A v0.2 step ran, and its output was passed on. A flow starts over after each wait, and only its calls are remembered. Code that moves out of a step into the flow must [decide only on what is saved](../concepts/determinism.md): put the clock, random numbers and database reads into a `Run`.
- **A `defer` runs at each pause.** In a step it ran once per try. Keep it for closing things, and put a message into a call.
- **`Retry` does not repeat the function.** In v0.3 `Retry` on `Define` is for calls, and a job without calls is tried once. Give a plain job `JobRetry`. From its first call on, it needs `Retry`.
- **`Jitter` goes both ways.** In v0.2 a `Jitter` of 0.2 made a delay up to 20% shorter. In v0.3 it is up to 20% shorter or longer, so a try can come later than before.
- **Delays double.** In v0.2 a `Backoff` without a `Factor` stayed the same. For a constant delay give `Max` the value of `Initial`.
- **`Until` also holds after a stop.** In v0.3 no try starts later than that, even when the program was down in between. The run then fails and waits for a person, see [Late tries](../concepts/errors-and-retries.md#late-tries). For work that may be late, use `Attempts` alone.
- **Snoozes are counted.** A v0.2 step could snooze for ever, up to 30 days at a time. In v0.3 the 101st snooze of a call or a job fails it. If you poll for days, snooze longer, or write a loop with `Sleep` and a `Do`.
- **`Timeout` on `Define` is for the whole run.** In v0.2 `Workflow.Timeout` was the default for each step. Put `Timeout` on the calls.
- **`Attempt` counts something else.** `StepInfo.Attempt` counted tries. `RunInfo.Attempt` is 1 for a new run and grows only when somebody resets it. If your code acts on the last try, act on the error that the call returns: it always comes after the last try.

**Around them:**

- **A failed run keeps its key.** In v0.2 the key was free as soon as the run had failed, and the next enqueue started a new run. In v0.3 a failed run waits for a person, who can continue it, [reset it from a call](../concepts/recovery.md) or cancel it. Until then `Start` with that key returns [`ErrExists`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables). If the work should simply start again, cancel the failed run first.
- **A second start is an error you can see.** v0.2 returned the first run and no error. v0.3 returns the first run's handle and `ErrExists`, and `ErrKeyConflict` if the input is another one. Treat the first as success, as before, unless the run it names has failed.
- **An action starts a flow once per input.** A second start without a `Key` finds the run of the first one and says `ErrExists`. For two equal runs give each a `Key`, with `KeepKey`.
- **A signal has one receiver.** One v0.2 event woke every run that waited for its name and key, and an event nobody waited for was no error. `Send` names one run, and returns `ErrNotFound` or `ErrRunEnded` when it cannot reach it. Keep the run's ref beside your refund, or start the run with a key and [`KeepKey`](https://pkg.go.dev/github.com/ubgo/workflow#KeepKey) and send to that. A key without `KeepKey` is refused.
- **Equal limit keys share a limit.** A v0.2 limit belonged to its workflow unless it had a `Scope`. In v0.3 two flows whose keys are both `acct-7` share the slots. Put the flow's name into the key if you do not want that.
- **A run stays on its version.** A v0.2 worker took runs of all older versions unless you set `MinVersion`. In v0.3 only a body with the run's version takes it, or one with `UpgradeFrom`. Read [Versions](../concepts/versions.md) before the first change after the move.
- **Names must stay, and must be simple.** A flow's name, the ids of its calls and the names of its actions are how a saved run is found again. These names, and a schedule's, have letters, digits and `. _ - : @ + =`; a run's key may also have `/`. A v0.2 name such as `billing/sync` needs another one.

## The order of a move

1. **Write the flows** on a branch. Begin with a list of every workflow, and of every place that starts a run, sends an event or reads a status.
2. **Test them side by side.** Keep the old code in a second checkout. Give both the same fake services and the same inputs, and compare what they did. Then add a `Check` for each path.
3. **Stop what starts runs**: web handlers, schedules, message consumers, and other programs that enqueue. Leave one old binary at work, without its scheduler: the SQL and Redis drivers of v0.2 have the option `WithoutScheduler`. Hatchet fires its schedules [with no worker at all](leaving-hatchet.md#the-evening). Do not stop what sends events to runs that wait, such as the desk's yes to a refund. The runs of the memory driver are gone when the process stops, so let them finish first.
4. **Write down the ticks you miss.** From now on no schedule fires until step 6. List what would have fired, and start by hand what is still wanted ([code](leaving-hatchet.md#the-evening)).
5. **Let the old binary finish.** List its runs that are `scheduled`, `queued`, `running`, `waiting` or `retrying`, until there are none. Then settle the failed ones, because the new program does not know them. **Look before you retry one there**: by default v0.2 forgets what `Memo`, `Spawn` and `AwaitChild` did in a failed run, so `Retry` does that work again, the charge and the finished children included. Only an app that used `JournalKeepFailed` is safe from that.
6. **Stop the old binary and start the new one.** First move what sends events to `Send`, and then switch on everything that starts runs. Keep the old binary and its tables: you may need them to look at an old run.

Between steps 3 and 6 nothing new starts, so look first at how long your runs take. Three kinds of run need a decision of yours:

- **Delayed for days, or waiting for days.** A reminder for next week or a refund that waits three days for the desk would hold up the evening. Hand them over: [Handing over work that waits](handing-over-from-v0.2.md) has the code for both programs.
- **Waiting with no time limit, or polling for ever.** It may never end by itself. Send it the event it waits for, or note what it has done, cancel it, and finish its work by hand or with a flow written for that.
- **Shown to your users.** A page that reads the result of an old run by its ref finds nothing in the new program. Copy the results you still show into your own tables.

If the runs are in a SQL database, [the next part](#the-change-over-on-a-database) makes the pause shorter, because most of the work is done before it.

**Do not make it a rolling deploy.** Neither program knows the runs, keys and limits of the other, and there is no bridge. An order sent twice could start one run in each, and both would charge the card. A limit of one would let two through.

## The change-over on a database

Maria's app keeps its runs in Postgres, and so will the new one. Nothing has to move: **the new tables stand beside the old ones, and nothing is copied.** Those of v0.2 begin with `wf_`, those of v0.3 with `flow_`. Each version reads and changes only its own.

**Days before.** Release the old program once more, still on v0.2, with a way to start its worker without the scheduler (step 1 below) and, if you need it, the hand-over. Then run [`Migrate`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#Store.Migrate) of the new program on the live database. Then count what is open. This tells you how long the pause would be today:

<!-- snippet: examples/moving-from-v0.2/changeover_test.go#left -->
```go
// left counts the runs of v0.2 that have not ended, by status.
func left(ctx context.Context, db *sql.DB) (map[string]int, error) {
	rows, err := db.QueryContext(ctx, `SELECT status, count(*) FROM wf_runs
		WHERE status IN ('scheduled', 'pending', 'active', 'failing') GROUP BY status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := map[string]int{}
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		runs[status] = n
	}
	return runs, rows.Err()
}
```

A run that waits for the desk counts as `active` here. When the result is empty, all runs are over. If you gave the old tables a prefix of your own, write it in place of `wf_`.

**The evening.**

1. **Stop what starts runs**, as in step 3 above: the web handlers, the consumers and all old workers but one. This is the line that keeps the last one from firing schedules:

<!-- snippet: examples/moving-from-v0.2/testdata/v02sql/main.go#drain -->
```go
opts = append(opts, sqlstore.WithoutScheduler()) // the last old worker: it finishes runs and fires no schedule
```

2. **Look at the outbox**, if you use the one of v0.2. Its entries are jobs that are not runs yet, so the query above does not see them. The relay must go on until the table `wf_outbox`, or `wf_outboxes` in the last releases, has no entry that is `pending`. An entry that is `dead` was given up: requeue it now, or start its work by hand later. **Look at open batches** too, if you use them: `Then` and `Finally` start only after the last job has ended, and are tried again later when that fails. `left` can be empty while one is still owed.
3. **Wait until `left` is empty.** Runs that will not end by themselves need the decisions listed above. Settle the failed ones too: `SELECT workflow, id, err FROM wf_runs WHERE status = 'failed'`.
4. **Stop the last old worker.** From here on nothing old can act.
5. **Start the new workers, then the new web processes**, and switch the senders of events to `Send`.

A test does these steps on one file with both versions: [changeover_test.go](../../examples/moving-from-v0.2/changeover_test.go).

**What the new program does not know:**

- **Old keys.** An order that v0.2 has finished can be started again in v0.3 under the same key. If a sender may repeat an old message, as many webhooks do for days, check your own tables before you start a run.
- **Old limits.** The new limits begin at zero. That is right only because no old run is left.
- **Old schedules.** The new workers write theirs when they start, and the first tick is the next one from then on.

**The way back.** Until step 5 you can start the old program again. Runs you cancelled stay cancelled, so what you handed over must be [taken back](handing-over-from-v0.2.md#calling-it-off). After it, go back only in the same way: stop the starters, let v0.3 finish its runs, and start v0.2.

**Afterwards.** Keep the `wf_` tables as long as somebody may ask about an old order. When you drop them, make a backup first, and check that no table of the new program is on your list.

## Pitfalls

- **Repeating an old order in the new app.** An order that was charged by v0.2 and failed at the courier has a different idempotency key in v0.3, because it is a new run. The bank would charge again. Finish it by hand or with the old binary, after a look at the bank's page. An app that sends the bank a key of its own, such as the order's number, in both versions is safe from this.
- **`RetryPolicy{Max: 2}` left as it was.** It compiles, but in v0.3 `Max` is a delay, and without `Attempts` the policy is refused with `ErrMisuse`. Write `Attempts` as the old `Max` plus one.
- **An effect left between the calls.** A mail sent from a line of the flow is sent again after each wait. Everything that was a step stays a call.
- **Moving and improving at once.** Keep the behaviour the same, compare, release, and improve later.

## Next

- [Your first flow](../start/first-flow.md): the words of v0.3, in one example.
- [Determinism](../concepts/determinism.md): the one rule that v0.2 steps did not have.
- [Errors and retries](../concepts/errors-and-retries.md): policies, and errors you recognise after they were saved.
