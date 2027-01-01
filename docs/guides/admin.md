# The admin page: let people look, and let some of them act

The lamp shop has grown. There is one in Lisbon and one in Oslo, and the head office with Maria. When a parcel does not leave, Bob in Lisbon phones Maria, and she looks the run up in her terminal. That is four calls a day. Bob should see his own orders himself, and put them right. He should not see those of Oslo. Carol in Oslo may look, but not change anything. And when something was changed, Maria wants to know who did it.

The module [`admin`](https://pkg.go.dev/github.com/ubgo/workflow/admin) has a web page for this. It is part of your app: no other server, no other login, and nothing is loaded from elsewhere. The page [Operations](operations.md) explains what the buttons do, with the same words. This one is about the page itself, and who may use it. The program is [examples/admin](../../examples/admin/main.go).

## Put it into your web server

<!-- snippet: examples/admin/main.go#mount -->
```go
// mount puts the admin under /admin of the web server.
func mount(mux *http.ServeMux, eng *engine.Engine, login func(*http.Request) (Person, error), cursorKey []byte, log io.Writer) error {
	h, err := admin.NewHandler(
		admin.New(eng, admin.WithLabels()), // show the labels: the desk looks for its shop
		admin.Auth[Person]{Identify: login, Authorize: mayDo, Name: func(p Person) string { return p.Name }},
		admin.WithCursorKey(cursorKey),
		admin.WithAudit(func(_ context.Context, e admin.AuditEntry) {
			who, _ := e.Who.(Person)
			fmt.Fprintf(log, "audit: %s asked for %s, answer %d\n", who.Name, e.Action, e.Status)
		}),
	)
	if err != nil {
		return err
	}
	mux.Handle("/admin", http.StripPrefix("/admin", h))
	mux.Handle("/admin/", http.StripPrefix("/admin", h))
	return nil
}
```

- **Mount it twice**, for `/admin` and for `/admin/`, both with the prefix cut off. Then it works with and without the slash at the end.
- **The engine is one of your web process.** It needs no worker. One with [`StartOnly`](https://pkg.go.dev/github.com/ubgo/workflow/engine#StartOnly) will do.
- **[`WithCursorKey`](https://pkg.go.dev/github.com/ubgo/workflow/admin#WithCursorKey) is a secret** of at least 32 random bytes. It seals the links from one page of a list to the next. All your web processes need the same one. Keep it where you keep your other secrets.
- **A page that gets no answer from the store ends with an error** after 30 seconds: 504, with the code `timeout`. Never with half of the runs. [`WithReadTimeout`](https://pkg.go.dev/github.com/ubgo/workflow/admin#WithReadTimeout) sets another time.

What the page shows, it gets from a JSON API beside it. The command `workflow` uses the same API, so a rule you write holds for both.

## Say who it is, and what they may do

`Identify` says who sends a request. Give it the login your app has already. Whoever it does not know gets the answer 401.

`Authorize` is asked before each thing, a read too. It returns nil for yes. **If you leave one of the two out, everybody gets 403.** There is no admin that is open by mistake.

<!-- snippet: examples/admin/main.go#person -->
```go
// Person is somebody who has logged in.
type Person struct {
	Name string
	Shop string // "" is the head office, which has every shop
	Boss bool   // may change runs, not only look
}

// mayDo is the rule of the chain. It returns nil for yes.
func mayDo(_ context.Context, r admin.Request[Person]) error {
	if !r.Action.ReadOnly() && !r.Who.Boss {
		return errors.New("only a boss changes runs")
	}
	if r.Who.Shop == "" {
		return nil // the head office
	}
	switch r.Action {
	case admin.ActionUI, admin.ActionFeatures, admin.ActionListRuns, admin.ActionListFailures, admin.ActionListChanged:
		return nil // a list leaves out each run that ActionShowRun refuses
	case admin.ActionShowRun, admin.ActionPlanReset, admin.ActionResetRun, admin.ActionResumeRun, admin.ActionCancelRun, admin.ActionSend:
		if r.Resource.Labels["shop"] == r.Who.Shop {
			return nil
		}
	}
	return errors.New("this belongs to the head office")
}
```

Read the rule from the top. Looking is for everybody, changing is for a boss. The head office may do all of it. A shop gets the lists, and of the runs only those with its own label. Everything else is refused to a shop, also an action that a later release adds.

Bob, Carol and Maria ask, and somebody who has no login:

<!-- snippet: examples/admin/output.txt#rule -->
```text
maria sees 6 orders
bob sees 3 orders
carol sees 3 orders
bob opens an order of oslo: 404 Not Found
bob opens the schedules: 403 Forbidden
audit: carol asked for runs.cancel, answer 403
carol cancels an order of her shop: 403 Forbidden
audit: bob asked for runs.cancel, answer 200
bob cancels an order of his shop: 200 OK
mallory opens the list: 401 Unauthorized
the order of lisbon is cancelled
```

Look at two of these answers:

- **Bob sees three orders of six**, and the list says nothing about the rest. For a list, `Authorize` is asked once about the list and then about each run in it. The runs it refuses are left out.
- **The order of Oslo does not exist for Bob.** He gets 404, as for an id that he made up. Otherwise he could find out which runs there are.

The label `shop` is set when a run starts, with [`workflow.Labels`](https://pkg.go.dev/github.com/ubgo/workflow#Labels). A run without it is seen by the head office only.

Queues, schedules, versions and workers belong to no run. The page shows them whole or not at all, so the rule above keeps them for the head office.

## What the page shows

The list has every run, with what it waits for or why it stopped:

![The list of runs. A failed and a changed run are marked in red, with their errors.](../screenshots/admin-runs.png)

A run that stopped says what to do, best first. Here the courier had no driver:

![A failed run. A box names the error, another one the three things that can be done, and below are the facts of the run and its calls.](../screenshots/admin-failed.png)

A run that waits for a signal has a field to answer it. The answer counts for the question on the page. If the run has gone on meanwhile, it is refused, and the page shows what the run waits for now.

**Reset** of a failed run names the calls it may begin at, each with its reason, and has the best one filled in. It always begins with a preview. It lists what stays and what runs again. The courier takes no key, so the page warns that a second request may book a second driver:

![The preview of a reset from the courier's call. The charge is kept, and the courier's call has a warning.](../screenshots/admin-preview.png)

`Reset now` sends exactly what the preview showed. If the run has moved on meanwhile, it is refused, and you look again.

## When a reset is refused

One courier said a clear no: "we do not go to this address". So the flow gave the money back, and then it failed. Maria tries to reset it from the charge:

![A refused reset. It says that the refund gave the charge back, lists what was done, and names the way on.](../screenshots/admin-refused.png)

A run that has given something back with `Compensating` only goes forward. After an `undo` a reset is refused too, unless it makes each call anew that was given back. The box knows nothing of a refund without the link: do not reset such a run. A second charge under the old key would do nothing at the bank, which still knows the key, and the goods would leave for free. The box says what was done, what was given back by which call, and the way on. Here that is a new run, after this one is cancelled, because it still holds the key of the order. The rule is explained in [Recovery](../concepts/recovery.md).

## Is anybody working?

The page `System` answers the question for a run that is `queued` and does not move. It lists the workers with the flows and versions each one has, and the versions that runs still need:

![The system page in dark colours: the health of the database, the live runs of each version, and two workers.](../screenshots/admin-system.png)

`Served: no body registered` means that no living worker has the code. A run that waits at a full limit says so on its own page: which limit, who holds it, and in red when the wait can never end by itself. Holders that you may not see are only counted. A run that somebody cancelled may still be `running`: its page then names the call that has not returned, because the run ends only with it. The other reasons are in [When nothing moves](operations.md#when-nothing-moves).

## What is hidden

| Shown | When |
|---|---|
| the run, its state, key, calls and times | always, to those who may see the run |
| the text of an error | always. So keep secrets out of the errors your code makes. The library's own never quote an input or a result |
| labels | with [`WithLabels`](https://pkg.go.dev/github.com/ubgo/workflow/admin#WithLabels) |
| inputs, results and values of signals | with [`WithPayloads`](https://pkg.go.dev/github.com/ubgo/workflow/admin#WithPayloads) |

Think twice before `WithPayloads`. An order has a name and an address in it, and then everybody who may see the run reads them.

A run's history also has what its child runs returned. Whoever may see the parent sees that. If they must not, they may not see the parent either. The preview of a reset is stricter. When it looked at a run that you may not see, it leaves out its notes and says how many.

## Who changed what

`WithAudit` hands you one entry for each change that somebody asked for, also when the answer was no. The lines with `audit:` above come from it. An entry has the person, the action, the run, the time and the answer. Write it where nobody at the desk can delete it. Reading is not recorded.

## Alerts are yours

The page shows what is wrong when somebody looks. It sends no mail and draws no charts. For those, let your app ask once a minute what somebody should look at, see [What to alert on](../start/production.md#what-to-alert-on).

## Try it

In a clone of the repository:

```sh
go run ./examples/admin -serve 127.0.0.1:8080
```

It prints a link for Maria, Bob and Carol. The shop is in memory, so press what you like. The pictures on this page come from the same shop, with `-shots docs/screenshots`.

## Pitfalls

- **A rule that lists what is forbidden.** The next release may have a new action, and it would be open. List what is allowed, and refuse the rest.
- **`r.Action.ReadOnly()` as the whole rule.** It gives a read-only view of everything, also of the other shops.
- **Checking the label with a filter in the browser.** `?label=shop=lisbon` helps to find runs. It keeps nobody out. The rule does.
- **An own key for each web process.** The second page of a list then answers 400, now and then, depending on which process gets the request.
- **A page over plain HTTP.** Its login travels with every request. Use HTTPS, and set your cookie to `Secure`, `HttpOnly` and `SameSite`.

## Next

- [Operations](operations.md): find a run that stopped, and what each button does.
- [Production](../start/production.md): workers, deploys and alerts.
