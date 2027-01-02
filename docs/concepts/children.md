# Children, branches and groups

Maria uploads an album with three photos. Each photo needs a small copy. Two of them take a second. The third file never arrived, and Maria will upload it again tomorrow. The two good photos should be ready now, and tomorrow she should not have to start from nothing.

So each photo gets a run of its own. A run that another run starts is a **child**. The album's run starts three children, waits for them, and hears how each one ended.

## Many children: Spawn

The child is a normal flow. It gets the photo's id and loads the file itself.

<!-- snippet: examples/children/main.go#resize -->
```go
// PhotoID names one photo. It is all a child is given.
type PhotoID struct {
	Album string `json:"album"`
	Photo string `json:"photo"`
}

// Resize makes one thumbnail. It loads the photo itself.
func Resize(lib *Library) workflow.Flow[PhotoID, string] {
	return workflow.Define("photo.resize", func(ctx workflow.Ctx, p PhotoID) (string, error) {
		file, err := workflow.Run(ctx, "load", func(context.Context) (string, error) {
			return lib.file(p.Photo)
		}, workflow.ReadOnly())
		if err != nil {
			return "", err
		}
		return workflow.Run(ctx, "thumbnail", func(context.Context) (string, error) {
			return "small-" + file, nil // the real work: seconds, or minutes
		})
	})
}
```

The parent calls [`Spawn`](https://pkg.go.dev/github.com/ubgo/workflow#Spawn) with one input per child. `Spawn` returns at once with a [`Group`](https://pkg.go.dev/github.com/ubgo/workflow#Group). Its [`Done`](https://pkg.go.dev/github.com/ubgo/workflow#Group.Done) is a signal like any other, sent once when every child has ended, so you wait for it with `Wait`. It needs no `Accepts`.

<!-- snippet: examples/children/main.go#group -->
```go
// Album is what Maria uploaded.
type Album struct {
	ID     string   `json:"id"`
	Photos []string `json:"photos"`
}

// ResizeAlbum gives each photo a run of its own and waits for all of them.
func ResizeAlbum(resize workflow.Flow[PhotoID, string]) workflow.Flow[Album, string] {
	return workflow.Define("album.resize", func(ctx workflow.Ctx, a Album) (string, error) {
		ids := make([]PhotoID, len(a.Photos))
		for i, p := range a.Photos {
			ids[i] = PhotoID{Album: a.ID, Photo: p}
		}
		group, err := workflow.Spawn(ctx, "resize", resize, ids)
		if err != nil {
			return "", err
		}
		all, err := workflow.Wait(ctx, "resized", group.Done())
		if err != nil {
			return "", err
		}
		report := fmt.Sprintf("%d ready, %d failed\n", all.Succeeded, all.Failed)
		for _, c := range all.Children {
			report += fmt.Sprintf("  %s: %s%s\n", a.Photos[c.Index], c.Out, c.Err)
		}
		return report, nil
	})
}
```

<!-- snippet: examples/children/main.go#group-run -->
```go
// The library has files for p1 and p2, and none for p3.
album := Album{ID: "summer", Photos: []string{"p1", "p2", "p3"}}
saved := []workflow.InlineOption{workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("summer")}
out, err := workflow.RunInline(ctx, ResizeAlbum(resize), album, saved...)
if err != nil {
	return err
}
fmt.Fprint(w, out)
```

<!-- snippet: examples/children/output.txt#group -->
```text
2 ready, 1 failed
  p1: small-beach.jpg
  p2: small-boat.jpg
  p3: load#0: photo p3 has no file
```

The full program is in [examples/children](../../examples/children/main.go).

A failed child does not fail its parent. The [`GroupResult`](https://pkg.go.dev/github.com/ubgo/workflow#GroupResult) counts the ends, and `Children` has them in the order of the inputs. What two out of three means is for your flow to decide.

As a run, a failed child waits for an operator only until its parent ends. Then it is cancelled, with its error kept, unless it is detached. So a list of failed runs does not show it any more. If somebody must look at it, return an error from the parent, or write it into a table of your own. [When a child failed](#when-a-child-failed) shows how to try it again.

`Spawn` is one saved call, whatever the number of children, so a parent of ten thousand children still has a short history. Two options help with big groups:

- [`CountsOnly`](https://pkg.go.dev/github.com/ubgo/workflow#CountsOnly) leaves the results of the children out of `Done`. Use it when the numbers are enough.
- [`ReportEach`](https://pkg.go.dev/github.com/ubgo/workflow#ReportEach) also sends a signal for each child as it ends. Wait on [`Ended`](https://pkg.go.dev/github.com/ubgo/workflow#Group.Ended) once per child you want to hear of.

This one shows the album as soon as two photos are ready:

<!-- snippet: examples/children/main.go#some -->
```go
// Preview shows the album as soon as two photos are ready.
func Preview(resize workflow.Flow[PhotoID, string]) workflow.Flow[[]PhotoID, string] {
	return workflow.Define("album.preview", func(ctx workflow.Ctx, ids []PhotoID) (string, error) {
		group, err := workflow.Spawn(ctx, "resize", resize, ids, workflow.ReportEach(), workflow.CountsOnly(), workflow.Detach())
		if err != nil {
			return "", err
		}
		ready := 0
		for range group.Size() {
			c, err := workflow.Wait(ctx, "one", group.Ended())
			if err != nil {
				return "", err
			}
			if c.Status == workflow.StatusDone {
				ready++
			}
			if ready == 2 {
				return "two photos are ready", nil
			}
		}
		return "too few photos", nil
	})
}
```

<!-- snippet: examples/children/output.txt#some -->
```text
two photos are ready
```

`RunInline` runs the children one after another. On a server they run at the same time, on as many workers as you have. See [Workers and storage](../start/workers.md).

## The input is who the child is

A child has no name that you give it. It is known by the id of the call that started it and by its input. This is why a restart in the middle of a `Spawn` never makes a child twice: the same photo is the same child.

It also means that **another input is another child**. So pass an id, and let the child load the data. Look at `PhotoID` above: it names the album and the photo, and nothing else. If the photo's caption were in there and somebody corrected a typo in it, the next attempt would start a new child for the same photo, and leave the old one behind. With the id alone it is the same child, and it reads the corrected caption.

Three rules follow:

- Two different items need two different inputs. Put the item's own id in.
- A second `Call` or `Spawn` in the same run is new work, also with the same id and the same input. A loop that pays again the next day, because the bank refused today, gets a new child each time.
- The place in the list does not matter. Sort the list another way, or add a photo at its front, and each photo keeps its child.

## What a child gets from its parent

| Setting | A child has |
|---|---|
| Labels | those of its parent |
| [`Priority`](https://pkg.go.dev/github.com/ubgo/workflow#Priority) | that of its parent, so the children of an urgent album are urgent too |
| Dry run | as its parent |
| Queue | the one you give with [`Queue`](https://pkg.go.dev/github.com/ubgo/workflow#Queue) at `Spawn` or `Call`, else that of its own flow |
| Limits and `Timeout` | those of its own flow. A `Timeout` at `Call` counts beside them |
| Source | none |

An engine can change the labels, the source, the queue and the priority of a child with [`InterceptStart`](https://pkg.go.dev/github.com/ubgo/workflow/engine#InterceptStart).

## When a child failed

Maria uploads the lost file. The album's run is over, with one photo missing. Start it again from the call that made the group, with [`ResetFrom`](https://pkg.go.dev/github.com/ubgo/workflow#ResetFrom):

<!-- snippet: examples/children/main.go#again -->
```go
lib.Photos["p3"] = "dog.jpg" // Maria uploads the lost file
again := append(saved, workflow.ResetFrom("resize#0"))
if out, err = workflow.RunInline(ctx, ResizeAlbum(resize), album, again...); err != nil {
	return err
}
fmt.Fprint(w, out)
```

<!-- snippet: examples/children/output.txt#again -->
```text
3 ready, 0 failed
  p1: small-beach.jpg
  p2: small-boat.jpg
  p3: small-dog.jpg
```

The same three children start again from their first line, the two good ones too. That is fine for a small copy of a photo. On an engine, `KeepDone` in the [`ResetRequest`](https://pkg.go.dev/github.com/ubgo/workflow/journal#ResetRequest) keeps the children that are done, and only the others start again. If a child charges a card, read [Recovery](recovery.md) first: it says what a second attempt does with a payment.

## One child: Call

[`Call`](https://pkg.go.dev/github.com/ubgo/workflow#Call) starts one child and waits for its result. It reads like a function call.

<!-- snippet: examples/children/main.go#call -->
```go
// Card makes a postcard of one photo: a child makes the small picture, and the
// parent goes on with its result.
func Card(resize workflow.Flow[PhotoID, string]) workflow.Flow[PhotoID, string] {
	return workflow.Define("card.make", func(ctx workflow.Ctx, p PhotoID) (string, error) {
		small, err := workflow.Call(ctx, "resize", resize, p)
		var child *workflow.RunError
		switch {
		case errors.As(err, &child):
			return "no card: " + child.Error(), nil
		case err != nil:
			return "", err
		}
		return "card with " + small, nil
	})
}
```

<!-- snippet: examples/children/main.go#call-run -->
```go
for _, photo := range []string{"p1", "p3"} {
	out, err := workflow.RunInline(ctx, Card(resize), PhotoID{Album: "summer", Photo: photo})
	if err != nil {
		return err
	}
	fmt.Fprintln(w, out)
}
```

<!-- snippet: examples/children/output.txt#call -->
```text
card with small-beach.jpg
no card: load#0: photo p3 has no file
```

When the child fails, `Call` returns an error. `errors.As` finds the child's [`RunError`](https://pkg.go.dev/github.com/ubgo/workflow#RunError) in it, with the child's status and its own error. A `Call` takes no `Retry`: the calls inside the child have their own.

### A child that did part of its work

A refusal speaks for one call. The run that made it may have done other work before. Parcel charges the customer, and then no courier goes to the town:

<!-- snippet: examples/children/main.go#parcel -->
```go
// Parcel is paid first and sent then.
func Parcel(s *Shop) workflow.Flow[string, string] {
	return workflow.Define("parcel.send", func(ctx workflow.Ctx, town string) (string, error) {
		if _, err := workflow.Do(ctx, "charge", Pay{s, "charge"}, town); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ship", Ship{s}, town) // with no courier there: Permanent(ErrNoCourier)
	})
}

// Order lets the customer collect the parcel, and pay at the counter, when it cannot
// be sent.
func Order(s *Shop, parcel workflow.Flow[string, string]) workflow.Flow[string, string] {
	return workflow.Define("order.place", func(ctx workflow.Ctx, town string) (string, error) {
		sent, err := workflow.Call(ctx, "parcel", parcel, town)
		switch {
		case err == nil:
			return sent, nil
		case workflow.IsPermanent(err): // the child did nothing, or gave all of it back
		case errors.Is(err, ErrNoCourier): // a clear no, but the child was paid: first the money
			paid, _ := workflow.LastCall(ctx)
			if _, rerr := workflow.Do(workflow.Compensating(ctx, paid), "refund", Pay{s, "refund"}, town, owed); rerr != nil {
				return "", errors.Join(err, rerr)
			}
		default: // nobody knows
			return "", err
		}
		return "collect it at the counter: " + err.Error(), nil
	})
}
```

<!-- snippet: examples/children/main.go#order-run -->
```go
shop := &Shop{Couriers: map[string]bool{"Bergen": true}}
for _, town := range []string{"Bergen", "Undredal"} {
	out, err := workflow.RunInline(ctx, Order(shop, Parcel(shop)), town, workflow.WithErrors(codes))
	if err != nil {
		return err
	}
	fmt.Fprintln(w, out, shop.Till)
}
```

<!-- snippet: examples/children/output.txt#order -->
```text
on its way to Bergen [charge]
collect it at the counter: parcel#0: ship#0: Undredal: no courier goes there; may still stand: charge#0 (undo.Plan says what does) [charge charge refund]
```

[`IsPermanent`](https://pkg.go.dev/github.com/ubgo/workflow#IsPermanent) is true for the error of a child only when the child did nothing, or gave everything back. Here it is false, because the charge stands, and the text names it. The code of the error is then `partial` in place of `permanent`. The same holds for `Result` and for `RunInline`.

**A person who reads this text asks [`undo.Plan`](https://pkg.go.dev/github.com/ubgo/workflow/undo#Plan) first, and pays or gives back after that.** The list is a careful one: a thing on it may be back already, when a refund got no answer, say. The steps are in [An error says "may still stand"](../libraries/undo.md#an-error-says-may-still-stand).

**The parent's code cannot ask it**, since `undo` refuses a run while one above it still works. Before it takes another way, it finds the child's own error with `errors.Is`, and then gives back what stands, or finishes it. Let the refund ask the provider what is left of the charge, for the same reason. When the text can name the refused call itself, here `ship#0`, an earlier try may have sent the parcel: return the error, and let a person look.

`Compensating` links the refund to the child, so a later reset knows of it, and the error of the parent does not name what was surely given back. When you return the error of the child after the refund, its text still has the list of the child, and your run adds its own behind it, or `; nothing of that is left`. The last word in the text is the one that counts. When the child gives its money back itself, the parent need not know, and `IsPermanent` is true.

After a reset the text can also name what an older attempt of the child did, such as a charge the child did not come to this time, or was refused before it asked for it. So can the error of any call that was refused after a reset with another input, such as another amount. Give that back too. `undo.Run` then refuses and names the charge, since it cannot see what your refund was for: look at the provider, and name the charge in `undo.Skip` when the money is back. Take the name from that refusal or from `undo.Plan`: they write `a1/charge#0` for `charge#0 of attempt 1`.

What counts as work that may stand:

- A call that is done and was not given back, unless its action says `ReadOnly` or `NoEffect`.
- A call that failed without a clear no, because nobody knows what it did.
- A child that still runs, that was detached, or whose end nobody knows.
- The work of an earlier generation, after `ContinueAsNew`, also when its history was deleted.

In a group the text of [`ChildResult.Err`](https://pkg.go.dev/github.com/ubgo/workflow#ChildResult) says the same.

### A child that takes too long

[`Timeout`](https://pkg.go.dev/github.com/ubgo/workflow#Timeout) on a `Call` ends the wait with `ErrTimeout` and cancels the child. Sometimes the child should go on: the poster is at the print shop, whether we wait or not. Add [`Detach`](https://pkg.go.dev/github.com/ubgo/workflow#Detach).

<!-- snippet: examples/children/main.go#print -->
```go
// Printed says that the print shop is done.
var Printed = workflow.NewSignal[string]("printed")

// Print waits for the print shop, which may take weeks.
var Print = workflow.Define("poster.print", func(ctx workflow.Ctx, p PhotoID) (string, error) {
	return workflow.Wait(ctx, "printed", Printed, workflow.Timeout(60*24*time.Hour))
}, workflow.Accepts(Printed))

// Poster waits three days for the poster. After that it tells the customer it
// will take longer, and the print goes on.
var Poster = workflow.Define("poster.order", func(ctx workflow.Ctx, p PhotoID) (string, error) {
	number, err := workflow.Call(ctx, "print", Print, p, workflow.Timeout(72*time.Hour), workflow.Detach())
	if errors.Is(err, workflow.ErrTimeout) {
		return "your poster takes longer", nil
	}
	return "your poster is ready: " + number, err
})
```

<!-- snippet: examples/children/output.txt#poster -->
```text
your poster takes longer
```

`Detach` also matters when the parent ends first, or goes on with `ContinueAsNew`. A child still running is cancelled then, because nobody is left to hear from it. With `Detach`, on a `Call` or a `Spawn`, it goes on. `Preview` above uses it: it returns after two photos, and the others still get their small copies.

`Detach` does not make the child free of its parent. When the poster fails, nobody can reset the poster alone: the reset goes through the parent, from the call that started it, also when the parent is done. What the parent did after that call is made again too. Only when the parent was cancelled, went on with `ContinueAsNew` or was deleted by the retention is the child reset alone. After a `ContinueAsNew` that lasts until the retention deletes the old generation: then start a new run. A child that is reset alone may pay, or give back, what it had told its parent nothing of. So the error of a parent that failed stops saying "permanent", and says that you ask `undo.Plan` before you pay or give back by hand.

Some work must be repaired without the parent, such as a letter that goes out beside a membership of many years. [Start](https://pkg.go.dev/github.com/ubgo/workflow#Flow.Start) its flow inside an action, without a `Key`. The start gets its key from the call and the input, so the action made twice starts one run. For two equal runs give each a `Key` with `KeepKey`. That run has no parent: a person can reset it alone, nothing cancels it with the member's run, and the member's run does not hear how it ended.

## Two things side by side: Go

For two short reads a child run is too much. [`Go`](https://pkg.go.dev/github.com/ubgo/workflow#Go) runs a function beside the rest of the flow, and [`Get`](https://pkg.go.dev/github.com/ubgo/workflow#Future.Get) waits for its result.

<!-- snippet: examples/children/main.go#branches -->
```go
// Cover reads two things at the same time and puts them together.
func Cover(lib *Library) workflow.Flow[string, string] {
	return workflow.Define("album.cover", func(ctx workflow.Ctx, album string) (string, error) {
		title := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Run(ctx, "title", func(context.Context) (string, error) { return lib.Title, nil })
		})
		photo := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			return workflow.Run(ctx, "photo", func(context.Context) (string, error) { return lib.file("p1") })
		})
		t, err := title.Get(ctx)
		if err != nil {
			return "", err
		}
		p, err := photo.Get(ctx)
		if err != nil {
			return "", err
		}
		return t + " on " + p, nil
	})
}
```

<!-- snippet: examples/children/output.txt#branches -->
```text
Summer on beach.jpg
```

Three rules for a branch:

- **It makes `Do`, `Run` and `Event` calls only.** `Sleep`, `Wait`, `Select`, `Call`, `Spawn` and another `Go` are refused, and the run fails with a message that says so. A branch is for work that is done now. Work that waits goes into a child.
- **It uses the `ctx` it is given**, not the one of the flow around it.
- **Each id is used once.** Two branches that call `Run(ctx, "read", ...)` cannot be told apart later. Name them `read-title` and `read-photo`.

Do not use Go's own `go` statement or an `errgroup` to make saved calls. Only the goroutines that `workflow.Go` starts may make them.

## Which one to use

| You have | Use | Why |
|---|---|---|
| two or three different things to do now, side by side | `Go` | no extra runs; everything is in one history |
| one thing that waits, takes long, or has many steps of its own | `Call` | it has its own run and its own history |
| a list, of any length | `Spawn` | one saved call in the parent, and each item fails alone |
| a job to start, and no need to wait for it | `Spawn` of one item, with `Detach` | it goes on when the parent has ended, but is [reset through the parent](#a-child-that-takes-too-long) |
| a job that a person must be able to reset alone | `Start` of a flow inside a `Do` | that run has no parent |
| two different flows at the same time | a `Spawn` of one item for each, then a wait for each `Done` | `Go` cannot make a `Call`. The parent cannot undo a `Spawn`, so each child undoes its own work when it fails. One that is [cancelled](giving-back.md#what-goes-together) undoes nothing |
| a few short steps, one after another | a loop with `Do` | the simplest: the same id each time, and the item's id in the input. While one is tried again, the next ones wait |
| a list whose items must go one at a time | a loop with `Do`, or with `Call` when an item waits | the next one starts when the last one ended |

If a loop has hundreds of rounds, the run's own history grows with it. Use `Spawn`, or see `ContinueAsNew` in [Waiting](waiting.md#runs-that-live-for-months).

## Pitfalls

- **Another way after a child's no.** The child may have charged before it was refused. Ask `IsPermanent`, and give back what stands, see [above](#a-child-that-did-part-of-its-work).
- **Data in the child's input.** A name, a price or a caption may be corrected. Pass the id.
- **A `Spawn` that nobody waits for.** When the parent ends, or goes on with `ContinueAsNew`, its children are cancelled. Wait for `Done`, or say `Detach`.
- **`Detach` for work that must be repaired alone.** A detached child that failed is reset through its parent, and the parent then makes its later calls again. [Start a flow inside a `Do`](#a-child-that-takes-too-long) for such work.
- **A wait on `Ended` without `ReportEach`.** That signal never comes, so the wait is refused.
- **A saved result with everything in it.** The parent reads the results of all its children each time it wakes. Return a path or an id, or use `CountsOnly`.
- **An index as an id.** `Go` branches named `read-0`, `read-1` change their meaning when the list changes. For a list use `Spawn`.

## Next

- [Waiting](waiting.md): signals, timeouts, and what "waits" means.
- [Recovery](recovery.md): run a parent or a child again.
- [Errors and retries](errors-and-retries.md): what a call does before it gives up.
