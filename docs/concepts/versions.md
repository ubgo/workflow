# Versions: changing the code while runs wait

On Monday Bob orders a book. The flow charges his card and then waits until the book is packed. On Tuesday the shop ships new code: from now on it reserves a book before it charges. On Wednesday the book is packed, and Bob's run wakes up. The new code would start with a reservation that Bob's run never made.

What should happen? Bob must not pay twice, and nobody should guess. So **a run keeps the version it started on**. New orders use the new code. Bob's order is finished by the old code, or by new code that says it knows the old way.

## A new version

This is Monday's code:

<!-- snippet: examples/versions/main.go#v1 -->
```go
// checkoutV1 charges, waits until the order is packed, and ships it.
func checkoutV1(charge, ship workflow.Action[Order, string]) func(workflow.Ctx, Order) (string, error) {
	return func(ctx workflow.Ctx, o Order) (string, error) {
		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, o)
	}
}
```

This is Tuesday's, with one more call at the top:

<!-- snippet: examples/versions/main.go#v2 -->
```go
// checkoutV2 also reserves the goods, before it charges.
func checkoutV2(reserve, charge, ship workflow.Action[Order, string]) func(workflow.Ctx, Order) (string, error) {
	return func(ctx workflow.Ctx, o Order) (string, error) {
		if _, err := workflow.Do(ctx, "reserve", reserve, o); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, o)
	}
}
```

The new body gets a number with [`Version`](https://pkg.go.dev/github.com/ubgo/workflow#Version), and the old one stays in the program:

<!-- snippet: examples/versions/main.go#define -->
```go
v1 := workflow.Define("checkout", checkoutV1(charge, ship), workflow.Accepts(Packed)) // Version(1) when you do not say
v2 := workflow.Define("checkout", checkoutV2(reserve, charge, ship), workflow.Version(2), workflow.Accepts(Packed))
```

On a server you register both. Each run goes to the body of its own version, and you delete the old one when no run of it is left. `worker.Register(v1, v2)` does that, and [`Versions`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Versions) of the engine counts the runs, see [Workers and storage](../start/workers.md). A failed run counts too: somebody may still start it again.

Keep the old body truly old. Move it to a file of its own, together with the types its calls take as input and every helper that decides something. A shared helper that you edit later changes both versions.

## One body for old and new runs

Sometimes you do not want two copies. A body with [`UpgradeFrom`](https://pkg.go.dev/github.com/ubgo/workflow#UpgradeFrom) also takes the runs of older versions, if it keeps their path. [`Info`](https://pkg.go.dev/github.com/ubgo/workflow#Info)`(ctx).Version` is the version the run started on, and it never changes under a waiting run, so you may branch on it. One kind of run needs care: one that an operator moved to an older version, see [A run that was moved back](#a-run-that-was-moved-back).

<!-- snippet: examples/versions/main.go#upgrade -->
```go
// checkoutBoth serves new runs, and the runs of version 1 on their old path.
func checkoutBoth(reserve, charge, ship workflow.Action[Order, string]) workflow.Flow[Order, string] {
	return workflow.Define("checkout", func(ctx workflow.Ctx, o Order) (string, error) {
		if workflow.Info(ctx).Version >= 2 {
			if _, err := workflow.Do(ctx, "reserve", reserve, o); err != nil {
				return "", err
			}
		}
		if _, err := workflow.Do(ctx, "charge", charge, o); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", ship, o)
	}, workflow.Version(2), workflow.UpgradeFrom(1), workflow.Accepts(Packed))
}
```

## What each choice does to Bob's order

`RunInline` runs one body, so here we play the server and choose it by hand. `forgot` is the new code still called version 1, the usual mistake.

<!-- snippet: examples/versions/main.go#story -->
```go
bob, store := Order{ID: "bob-1", Cents: 900}, workflow.Store(filestore.Dir(dir))
try := func(what string, fl workflow.Flow[Order, string], o Order, opts ...workflow.InlineOption) {
	fmt.Fprintln(w, what)
	out, err := workflow.RunInline(ctx, fl, o, append(opts, store, workflow.RunIDOf(workflow.RunID(o.ID)))...)
	if err != nil {
		out = err.Error()
	}
	fmt.Fprintln(w, "  =>", out)
}
try("monday, version 1", v1, bob)
try("tuesday, the new code with the old number", forgot, bob, packed)
try("tuesday, the new code as version 2", v2, bob, packed)
try("wednesday, version 2 with UpgradeFrom(1)", checkoutBoth(reserve, charge, ship), bob, packed)
try("wednesday, a new order", checkoutBoth(reserve, charge, ship), Order{ID: "maria-2", Cents: 500}, packed)
```

<!-- snippet: examples/versions/output.txt#story -->
```text
monday, version 1
  charge bob-1
  => workflow: the run is waiting for signal packed
tuesday, the new code with the old number
  => workflow: the code no longer matches this run's history: new call reserve#0 while saved call charge#0 was not reached (the history must match the code exactly: raise the flow's Version and keep the old body for waiting runs)
tuesday, the new code as version 2
  => workflow: the run is pinned to another version of this flow: run bob-1 is on version 1, this body is version 2
wednesday, version 2 with UpgradeFrom(1)
  ship bob-1
  => ship-bob-1
wednesday, a new order
  reserve maria-2
  charge maria-2
  ship maria-2
  => ship-maria-2
```

The full program is in [examples/versions](../../examples/versions/main.go).

Look at the second try. Before a run goes on, its saved calls must match what the code asks for: the same ids, actions and inputs. They did not, so the run stopped before anything was done. No reservation was made and no card was charged. The third try is refused even earlier: version 2 does not say it can serve a run of version 1, so nothing about the run changes.

## A changed run

A run that stopped this way has the status `changed`, and its error is [`ErrChanged`](https://pkg.go.dev/github.com/ubgo/workflow#pkg-variables). It is not lost. Its history is as it was, and signals that arrive are kept. The message names the first difference. You have three ways on:

- **Fix the code and run it again.** Bring the old body back, or ship one with `UpgradeFrom` and a branch, as on Wednesday above. This is nearly always right.
- **Reset it** from a call before the difference, with a body that serves its version. A reset never changes the version, not even one from the start: the run stays on the path of its old version. If the message says that a call was saved with another input, look first at what that call did: from a reset it goes out with a new key, and a payment that was made is made again. If it says that a call was saved with another action, the new action gets the old key: at another provider that key says nothing, so a payment that was made there is made a second time here. [`undo.Run`](../libraries/undo.md) then asks a person about both. Read [Recovery](recovery.md) first.
- **Cancel it** and start a new run. This is the only way onto the new path.

A run that waits for a child stops too when the child has changed, and its error names the child. Then act on the child: the run above goes on by itself. See [A changed run](../guides/operations.md#a-changed-run) in the guide for operators.

## A run that was moved back

An operator can move a run to another version with [`Move`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Move), for example back from 2 to 1 when version 2 has a bug. The body of version 1 then runs it, but `Info(ctx).Version` still says 2, the version the run started on.

So keep the body of version 1 until the runs you moved back are gone. A body of version 2 with `UpgradeFrom(1)` would take such a run too, and its branch on `Info(ctx).Version` would go the new way, which is not the way the run went. The run then stops as changed before any new call is made. Put the body of version 1 back and call [`Resume`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Resume): it goes on where it was.

Look at the state of a run that lives on with `ContinueAsNew` before you move it back: when version 2 has converted it, version 1 cannot read it, and may take a price for 0.

There is one limit. If the new way makes all the calls the run has saved, and then more of its own, nothing differs from the history, and the run goes on the new way.

## Which changes need a new version

Ask one question: would the new code make the same calls, with the same inputs, as the old code did? If not, it is a new version.

| Change | Before | After | New version? |
|---|---|---|---|
| a call before or between saved ones | `charge`, `ship` | `reserve`, `charge`, `ship` | yes: waiting runs stop as changed |
| a call at the end | `charge`, `ship` | `charge`, `ship`, `thanks` | yes: runs that wait earlier would go on, but while old and new programs run side by side an old one could get a run that has the new call |
| a call removed | `charge`, `ship` | `ship` | yes |
| a call's id | `Do(ctx, "charge", ...)` | `Do(ctx, "pay", ...)` | yes |
| a call's action | `Do(ctx, "charge", card, o)` | `Do(ctx, "charge", invoice, o)` | yes |
| a call's input | `Order{Cents: 5}` | `Order{Cents: 500}` | yes |
| the signal of a wait | `Wait(ctx, "packed", Packed)` | `Wait(ctx, "packed", Boxed)` | yes |
| a rule that decides about a call | always `ship` | `ship` when `Cents >= 100` | yes |
| a new field in a call's input | no `Note` | `Note` tagged `json:"note"` | yes: the empty note is written, so the input differs |
| the same, left out when empty | no `Note` | `Note` tagged `json:"note,omitempty"` | no, while it stays empty |
| code inside an action | posts to the old address | posts to the new address | no: a finished call is not run again |
| the `Retry` of a call | 3 attempts | 9 attempts | no: the next try uses it |
| `Detach`, `ReportEach` or `CountsOnly`, added or taken away | `Call(ctx, "print", printing, o)` | the same with `Detach()` | yes |
| the length of a sleep or a timeout | `Sleep(ctx, "night", 1h)` | `Sleep(ctx, "night", 9h)` | no: a run that sleeps, waits or has called a child already keeps the time it saved |
| what is returned after the last call | `return "done"` | `return "shipped"` | no |
| the name of a Go type | `Order` | `BookOrder` | no: the JSON counts, not the type |
| the version of a child flow | `Version(1)` | `Version(2)` | no: a parent that waits remembers the child's name only |

A `Timeout` for the whole run that a deploy adds or changes counts for the runs that are there too, but a run that waits already learns of it at its next pass only: when its signal comes, or its sleep is over.

## Runs that go on for years

A run that uses [`ContinueAsNew`](waiting.md#runs-that-live-for-months) keeps its version from one generation to the next. Otherwise a new body could read an old state wrongly, and nobody would notice. A new body says that it can read the state of older generations with [`ContinueFrom`](https://pkg.go.dev/github.com/ubgo/workflow#ContinueFrom). The body converts an old state when `Info(ctx).Version` is the new one **and** the state itself says that it is old.

<!-- snippet: examples/versions/main.go#plan -->
```go
// Plan is the state of version 1: a price in whole euros.
type Plan struct {
	Customer string `json:"customer"`
	Months   int    `json:"months"`
	Euros    int    `json:"euros,omitempty"`
	Cents    int    `json:"cents,omitempty"` // since version 2
}

// billingV2 keeps the price in cents. A month that began on version 1 is charged in euros,
// as it began. The next one begins on version 2, and has cents. Each question is needed: the
// version says how this month began, and the euros say that the state is still the old one.
func billingV2(charge workflow.Action[Plan, string]) workflow.Flow[Plan, string] {
	self := workflow.Ref[Plan, string]("billing")
	return workflow.Define("billing", func(ctx workflow.Ctx, p Plan) (string, error) {
		if workflow.Info(ctx).Version >= 2 && p.Euros > 0 {
			p.Cents, p.Euros = p.Euros*100, 0
		}
		return month(ctx, self, charge, p)
	}, workflow.Version(2), workflow.UpgradeFrom(1), workflow.ContinueFrom(1))
}
```

`month` holds what both versions do: it sleeps a month, charges, and continues as new. Three customers pay 20 euros a month. Version 2 comes while Acme is in the first month, and Bolt and Cora in the second. An operator also moves Cora's run to version 2:

<!-- snippet: examples/versions/output.txt#billing -->
```text
acme: 20 euros, 2000 cents, 2000 cents
bolt: 20 euros, 20 euros, 2000 cents, 2000 cents
cora: 20 euros, 20 euros, 2000 cents, 2000 cents
```

Every month costs 20 euros. Do not convert on `Info(ctx).PrevPin`, the version that the generation before was pinned to. Bolt's second and third month both have 1 there, so the price would be converted twice, and every later month would cost 0. Cora's third month has 2 there, and its state is still old.

**Wait first, then go on.** A generation gets its version when the one before calls `ContinueAsNew`, and not when it first does something. So a long wait belongs before `ContinueAsNew`, and not at the top of the next generation:

<!-- snippet: examples/versions/rent.go#rent -->
```go
// goesOnFirst is the wrong order: the next year begins at once, on the version of today, and
// that one waits. A deploy in these twelve months reaches the rent after the next.
func goesOnFirst(charge Charge, opts ...workflow.DefineOption) workflow.Flow[int, string] {
	return workflow.Define("rent.late", func(ctx workflow.Ctx, y int) (string, error) {
		if err := workflow.Sleep(ctx, "january", year); err != nil {
			return "", err
		}
		if err := charge(ctx, y); err != nil {
			return "", err
		}
		return "", workflow.Ref[int, string]("rent.late").ContinueAsNew(ctx, y+1)
	}, opts...)
}

// waitsFirst is the right one: it charges, waits, and goes on when the next rent is due. So
// start the first year when its rent is due, with At.
func waitsFirst(charge Charge, opts ...workflow.DefineOption) workflow.Flow[int, string] {
	return workflow.Define("rent", func(ctx workflow.Ctx, y int) (string, error) {
		if err := charge(ctx, y); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "january", year); err != nil {
			return "", err
		}
		return "", workflow.Ref[int, string]("rent").ContinueAsNew(ctx, y+1)
	}, opts...)
}
```

Both take a rent each January. Version 2 is deployed in the summer of 2028:

<!-- snippet: examples/versions/output.txt#rent -->
```text
rent.late: 2028 by version 1, 2029 by version 1, 2030 by version 2
rent: 2028 by version 1, 2029 by version 2, 2030 by version 2
```

In the first flow the year that waits for January 2029 was there already, so the deploy came too late for it. Even in the right order a price that changes on a date belongs to the date: let the code ask for the year it charges, not for the version.

**A field that changes its type needs a new name.** In version 1 a course has one teacher, a text. Version 2 wants a list:

<!-- snippet: examples/versions/retyped.go#retyped -->
```go
// Course is the state of version 1: each year of a pupil has one teacher.
type Course struct {
	Pupil   string `json:"pupil"`
	Years   int    `json:"years"`
	Teacher string `json:"teacher"`
}

// CourseWrong has the list under the old name. Every run of version 1 stops on it.
type CourseWrong struct {
	Pupil    string   `json:"pupil"`
	Years    int      `json:"years"`
	Teachers []string `json:"teacher"`
}

// CourseV2 has the list under a name of its own, beside the old field.
type CourseV2 struct {
	Pupil    string   `json:"pupil"`
	Years    int      `json:"years"`
	Teacher  string   `json:"teacher,omitempty"` // only in a state of version 1
	Teachers []string `json:"teachers,omitempty"`
}

// courseV2 brings a state of version 1 into the new form, once.
func courseV2() workflow.Flow[CourseV2, string] {
	return course(func(c *CourseV2) int {
		if c.Teacher != "" {
			c.Teachers, c.Teacher = []string{c.Teacher}, ""
		}
		c.Years--
		return c.Years
	}, workflow.Version(2), workflow.ContinueFrom(1))
}
```

A program with `CourseWrong` starts, and all looks well until the first course goes on as new. Then its state cannot be read, and the run stops as changed. So does each other one in turn, perhaps all of them in one summer night:

<!-- snippet: examples/versions/output.txt#retyped -->
```text
september, version 1: waiting, on version 1
the wrong version 2 is there: waiting, on version 1
a year later: changed, on version 2
the right version 2, and a reset: waiting, on version 2
{Pupil:ann Years:0 Teacher: Teachers:[ines]}
```

Nothing is lost. Deploy the corrected type, and [reset](recovery.md) each run from `"~body"`: `Resume` refuses a run that stopped before its first call. Runs that were started on the wrong version hold the list under the old name, so they need a type that reads both. It is easier to find the mistake before: both [checks](#check-before-you-deploy) do.

With only `UpgradeFrom`, a run would stay on version 1 for ever. With only `ContinueFrom`, the old body must stay to finish the current generation.

## Saved values and new types

A run saves values as JSON and reads them back, perhaps weeks later, with the types of today. The rule is the one of `encoding/json`:

<!-- snippet: examples/versions/main.go#decode -->
```go
// CardV1 is what version 1 of the code saved. Token stands for the card at the provider:
// what a run saves is no place for its number.
type CardV1 struct {
	Token string `json:"token"`
	Limit int    `json:"limit"`
	Bank  string `json:"bank"`
}

// CardV2 is what today's code reads: Limit has a new name, Bank is gone, and
// Country is new.
type CardV2 struct {
	Token   string `json:"token"`
	Max     int    `json:"max"`
	Country string `json:"country"`
}

// CardV3 says that a limit nobody saved must never be read as zero.
type CardV3 struct {
	Token string `json:"token"`
	Max   int    `json:"max" workflow:"required"`
}
```

A run saved a `CardV1` with the token `tok_7` and limit 500. Today's code reads a `CardV2`:

<!-- snippet: examples/versions/output.txt#decode -->
```text
{Token:tok_7 Max:0 Country:}
```

- A **new** field reads as its zero value.
- A **removed** field is ignored.
- A **renamed** field is both: the old one is ignored and the new one is zero. The limit of 500 became 0, with no error.

So let the zero of a new field mean what was true before it existed, and treat a rename as a new version. A value that cannot fit at all, a text read into a number, stops the run as changed.

Where a zero would do harm, tag the field `workflow:"required"`, as `CardV3` does. Then the run stops as changed, before anything acts on the zero:

<!-- snippet: examples/versions/output.txt#required -->
```text
workflow: the code no longer matches this run's history: saved bytes do not decode into this type: the result of card#0, written by pay v1 (main.CardV1), read by pay v1 (main.CardV3): a required field is missing at "max"
```

Four rules for `required`:

- **It asks whether the field was saved**, not whether it is zero. A saved `0` is fine. A saved `null` counts as missing.
- **It looks only into objects that are there.** If `Card *Card` is absent from the saved value, nobody misses the card's limit. Tag `Card` itself when it must be there. A whole value that is `null` is not such a case: where the type is a struct, and not a pointer, it counts as `{}`.
- **A handle does not ask.** `Handle.Result` and `Final` read the output of a run leniently: a field that was not saved is its zero, so that a web server one release behind or ahead keeps working. Look at such a field before you act on it.
- **The JSON tags beside it must be plain**: a name of letters and digits, or no name, and no option but `omitempty`, `omitzero` and `string`. Some other tags mean one thing in one Go version and another thing in the next, so the library refuses such a type and says which field. A type of the flow itself (input, output, signal) is refused before the run starts, and the type of a call when the run reaches that call:

<!-- snippet: examples/versions/main.go#refused -->
```go
// Refused has a tag beside a required field that not every Go version reads
// the same way.
type Refused struct {
	Max   int       `json:"max" workflow:"required"`
	Until time.Time `json:"until,format:DateOnly"`
}
```

<!-- snippet: examples/versions/output.txt#refused -->
```text
call card: workflow: misuse: main.Refused has a workflow:"required" field (Max), and the json tag of its field Until means different things to different Go versions, so the required field cannot be checked: give it a json name of letters and digits, or none, and no option but omitempty, omitzero and string
```

## Check before you deploy

Two checks find a forgotten version before your customers do.

**Replay saved runs.** [`workflowtest.ReplayDir`](https://pkg.go.dev/github.com/ubgo/workflow/workflowtest#ReplayDir) takes a folder of saved runs and goes through each with the new code. No action runs. It fails the test for each run the new code would stop, and for a done run whose calls the new code would change. It also fails when you deleted an old body too early.

<!-- snippet: examples/versions/main_test.go#gate -->
```go
// dir holds saved runs, and flows() is every flow the new release registers.
workflowtest.ReplayDir(t, dir, flows())
```

**Compare the types.** The tool `workflowvet` keeps the shapes of your saved types in a file, `workflow.types.json`, beside the code. Commit it with each release. The tool fails when a field was removed, renamed or got another type. For the card above it says that the field is "now called max, so each side reads the other's as empty". Run it with `go run github.com/ubgo/workflow/workflowvet/cmd/workflowvet@v0.3 ./...`, and add `-types-update` to write the file.

[Testing](../start/testing.md) shows how to save the runs and how to put both checks into your build.

## Pitfalls

- **The old number on new code.** The run stops, which is safe, but it stops in production. Let the replay check find it.
- **An old body deleted too early.** Its runs wait, and no program can serve them. Bring it back, and they go on.
- **Another library's type as a call's input.** An update of that library may add a field, and every waiting run stops. Copy what you need into a type of your own.
- **A branch on something else than the version.** A date or a setting may change while a run waits. `Info(ctx).Version` does not.

## Next

- [Recovery](recovery.md): starting a stopped run again, from where you choose.
- [Determinism](determinism.md): why the same code must ask for the same calls.
- [Testing](../start/testing.md): the checks of this page in a build.
