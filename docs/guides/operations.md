# Operations: look at a run, and put it right

On Monday morning Maria opens her terminal. Alice's lamp was paid for and packed, and then the courier had no driver. Bob's order stopped after a deploy. And a third order should not start before the new code is out. Nobody has lost money, and nobody has to touch the database. She needs one command to find each run, one to see what happened, and one to put it right.

This page goes through her morning. The commands are those of the program `workflow`, which talks to the admin of your app. What each one does you can also do in Go, or on a web page. The program is [examples/operations](../../examples/operations/main.go).

## Three ways to the same thing

| Way | Take it for |
|---|---|
| the engine: [`eng.Query`, `eng.Resume`, `eng.Reset`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine) | code of your own |
| the module [`admin`](https://pkg.go.dev/github.com/ubgo/workflow/admin): a JSON API and [a web page](admin.md) | people with a browser |
| the module [`cli`](https://pkg.go.dev/github.com/ubgo/workflow/cli): the command `workflow` | a terminal and scripts. It calls the JSON API |

### Who may do what

The admin runs inside your app, behind your login. As long as you give it no rule, it answers every request with 403.

<!-- snippet: examples/operations/main.go#handler -->
```go
// adminHandler is the shop's admin, under /admin of its web server. allowed is the
// shop's own login: it names the person of a request, or returns an error.
func adminHandler(eng *engine.Engine, allowed func(*http.Request) (string, error), cursorKey []byte) (http.Handler, error) {
	return admin.NewHandler(admin.New(eng), admin.Auth[string]{
		Identify: allowed,
		Authorize: func(_ context.Context, r admin.Request[string]) error {
			if r.Action.ReadOnly() || r.Who == "maria" {
				return nil // everybody at the desk may look, only Maria may change
			}
			return errors.New("only maria changes runs")
		},
		Name: func(person string) string { return person },
	}, admin.WithCursorKey(cursorKey))
}
```

Mount the handler with `mux.Handle("/admin/", http.StripPrefix("/admin", h))`, and the page is at `/admin/`. It shows no input, no result and no label of a run, unless you turn that on with [`WithPayloads`](https://pkg.go.dev/github.com/ubgo/workflow/admin#WithPayloads) and [`WithLabels`](https://pkg.go.dev/github.com/ubgo/workflow/admin#WithLabels). Error messages are always shown, so keep secrets out of them. [`WithAudit`](https://pkg.go.dev/github.com/ubgo/workflow/admin#WithAudit) hands you a record of each change: who, what, which run.

The command finds the admin by two variables:

```sh
go install github.com/ubgo/workflow/cli/cmd/workflow@v0.3
export WORKFLOW_ADMIN_URL=https://shop.example.com/admin
export WORKFLOW_ADMIN_TOKEN=...
workflow help
```

If your login uses a cookie instead of a token, set `WORKFLOW_ADMIN_HEADER`. With `--json` every command prints JSON for a script. The exit code is 1 when something failed and 2 when the command was written wrongly.

## The states of a run

| State | What it means | What to do |
|---|---|---|
| `queued` | it is due, or will be at a set time, and no worker has it | nothing. If it stays: is there a [worker with its version](#when-nothing-moves), a pause, or a full limit? |
| `running` | a worker executes it now | nothing. After a crash it stays like this until the lease ends, 30 seconds |
| `waiting` | it sleeps, waits for a signal, for a child, or for the next try of a call | nothing, or [send it the signal](#send-what-a-run-waits-for) |
| `failed` | its code returned an error | find the cause, then [reset it](#a-failed-run) |
| `changed` | the deployed code no longer makes the calls that the run saved | [bring the old code back](#a-changed-run) |
| `done` | it returned a result | nothing. You can reset it, or [undo it](#undo-a-run-that-is-done) |
| `cancelled` | somebody ended it, or its time was up | it cannot go on, and it gave nothing back. If it took money, [undo it](#undo-a-run-that-is-done). Then start a new run |

**`failed` and `changed` are not ends.** Such a run waits for a person as long as it takes. It keeps everything it saved, the signals that arrive, and its key, so the same order cannot start a second time meanwhile. It holds no place under a limit.

## A failed run

What stopped, and why?

<!-- snippet: examples/operations/output.txt#failures -->
```text
$ workflow failures
RUN                                 FLOW   STATUS  PIN  ATTEMPT  DUE  ERROR
r_93b885adfe0da089cdf634904fd59f71  order  failed  1    1        -    courier#0: no driver today
```

The error begins with the call: `courier#0` is the first call with the id `courier`. `workflow inspect`, followed by the run's id, shows the whole run. At its end are the calls:

<!-- snippet: examples/operations/output.txt#calls -->
```text
CALL          KIND    STATUS                      TRIES  ENDED                 ERROR
charge#0      do      done                        1      2027-01-04T09:00:00Z  -
packed#0      wait    done                        0      2027-01-04T09:00:00Z  -
~in/packed#0  signal  done                        0      -                     -
courier#0     do      failed (may have happened)  1      2027-01-04T09:00:00Z  no driver today
```

The money was taken and the lamp is packed. The courier call failed, and `may have happened` is a warning: the error did not say that nothing was done. Perhaps the courier did book the parcel, and only the answer was lost.

`resume` would not help here. It runs the flow again over what is saved, and the failure of a call is saved too, so the run would fail again at the same place. To ask the courier once more, **reset** the run from that call. When you do not know from which one, give `workflow reset` the run's id alone: it lists the failed calls, and the `Spawn` of a failed child, the best one first, and changes nothing. Look first at what the reset would do:

<!-- snippet: examples/operations/output.txt#preview -->
```text
$ workflow reset r_93b885adfe0da089cdf634904fd59f71 --from courier#0 --preview
reset from courier#0, attempt 2
to do just this: the same command with --seen 7d0c41f2a95e4b1d8a36c5e09f12b7d4 instead of --preview
RUNS AGAIN  KIND  WAS     NEW KEY                                                         NOTE
courier#0   do    failed  i_55a54008ad1ba589aa210d2629c1df41/courier~h059198192cd0bba5#0  outcome unknown; sent again with no key to dedupe it
kept: charge#0, packed#0
```

Read two things in it. `kept` is what stays as it is: Alice does not pay again. The note says that the outcome of the old try is unknown, and that this action promises no key by which the courier could recognise a second request. So Maria calls the courier. There is no booking. When a driver is there again, she resets the run for real:

<!-- snippet: examples/operations/output.txt#reset -->
```text
-- the courier has a driver again
$ workflow reset r_93b885adfe0da089cdf634904fd59f71 --from courier#0 --seen 7d0c41f2a95e4b1d8a36c5e09f12b7d4
reset: r_93b885adfe0da089cdf634904fd59f71 is queued
courier: booked for order-1
$ workflow runs --status done
RUN                                 FLOW   STATUS  PIN  ATTEMPT  DUE  ERROR
r_93b885adfe0da089cdf634904fd59f71  order  done    1    2        -    -
```

`--seen` is copied from the preview: a mark that stands for all it showed. A reset without it is refused, since a reset can do something a second time and somebody has to look first. When a colleague was faster, or a child of the run has charged since, the preview is no longer true. Then the reset is refused too, and nothing is changed: look at the preview again.

What a reset keeps, which keys go out, and when it is refused, is on the page [Recovery](../concepts/recovery.md). Four things more belong to operations:

- **When the error ends with `may still stand: charge#0`.** The run was refused, and work that it did before was not given back, or nobody knows. Do not pay or give back by that text alone: ask `undo.Plan` first, and act after that. The steps are in [An error says "may still stand"](../libraries/undo.md#an-error-says-may-still-stand).
- **When to resume.** After you fixed an error in the flow's own code *after* its last call, and for a changed run. A resume never repeats a finished call.
- **A plain job**, which has no saved calls, has nothing to resume. Reset it with `--from ~body`, and it runs again from its first line.
- **Many at once.** When the bank was down for an hour, forty runs failed at the same call. `resume --all` is for runs that a resume can help. For a reset, list them with `workflow failures --flow order --json` and reset them one by one in a script. Ask for the preview of **each**: one of the forty may have paid before it failed. A call that sends its key may go out again while the provider knows that key, so do it the same day. Leave out each run whose call sends no key, or is older. [The engine](../layers/engine.md#repair-a-failed-run) has such a loop in Go.

## A changed run

On Friday somebody added a call to the flow and forgot to raise its version. Bob's order had started on the old code:

<!-- snippet: examples/operations/output.txt#changed -->
```text
-- a deploy with one call more, still called version 1
$ workflow send r_9e688c58a5487b8eaf69c9e1005ad0bf packed '"bob"'
send: r_9e688c58a5487b8eaf69c9e1005ad0bf is queued
$ workflow changed
RUN                                 FLOW   STATUS   PIN  ATTEMPT  DUE  ERROR
r_9e688c58a5487b8eaf69c9e1005ad0bf  order  changed  1    1        -    workflow: the code no longer matches this run's history: new call note#0 while saved call charge#0 was not reached (the history must match the code exactly: raise the flow's Version and keep the old body for waiting runs)
```

Nothing was done twice, and the parcel was not sent by code that does not fit. The run stopped before its next call. The signal is kept.

The cure is a deploy, not a command: put the old body back as version 1, and give the new one the number 2. See [Changing a flow](../concepts/versions.md). Then let the run go on. With `--all` and `--dry-run` you see first how many there are:

<!-- snippet: examples/operations/output.txt#resume -->
```text
-- a deploy with the old code as version 1 and the new one as version 2
$ workflow resume --all --status changed --dry-run
dry run: 1 runs match, nothing changed
$ workflow resume r_9e688c58a5487b8eaf69c9e1005ad0bf
resume: r_9e688c58a5487b8eaf69c9e1005ad0bf is queued
courier: booked for order-2
$ workflow changed
RUN  FLOW  STATUS  PIN  ATTEMPT  DUE  ERROR
```

`resume --all --status changed --flow order`, without the dry run, takes them all. If the old code is not there yet, they stop again in the same way, and nothing is harmed.

**When the error begins with `child r_… stopped as changed`,** the run itself fits. It waits for that child, and the child is what you act on: put its code right and resume the child by the id in the error. The runs above it then go on by themselves. If you resume only the upper run, it stops again with the same error. With several levels each error names the run below it, so follow them down to the one whose error is about its own calls. A child that saved no call since it last started has nothing to resume, and the command says so. Reset it with `--from ~body`.

## Send what a run waits for

A run that waits for an answer goes on when it gets it. Usually your app sends it. You can do it by hand when the webhook was lost:

```sh
workflow send RUN packed '"bob"' --delivery-id scan-7
```

The value is JSON, so a text needs its own quotes, and a signal that carries nothing has `null`. Spaces and the order of the fields do not matter. Text in place of a number is refused, and so is a missing field that the code tags [`workflow:"required"`](../concepts/versions.md#saved-values-and-new-types): correct it and send again, nothing was kept. (The program behind the command has to have registered the flow. If not, the value is kept, and the run stops as `changed` when it reads it.) **A misspelled field is dropped without a word**, and the flow reads a zero there. With a delivery id the same message counts once, even if the lost webhook still arrives, as long as both use the same id. `inspect` shows what a run waits for, and under `to answer` the whole command for each signal. The delivery id in it belongs to that one question: when the lost webhook may still come, put the id of the webhook there. If somebody else was faster, or the time limit is over, the answer is refused, and the next question does not take it. `inspect` the run again then.

## Pause

A pause keeps the runs of a flow, or of a queue, from being taken. Runs that a worker executes at this moment go on to their next wait or end. New runs can start, and they queue. A run that waits for a signal or a child is not taken again either, so a pause of the order flow also stops the parcels on their way. To hold only new work, put the step where it begins into a small flow of its own, and pause that one.

<!-- snippet: examples/operations/output.txt#pause -->
```text
$ workflow pause --flow order
pause: flow order
$ workflow queues
QUEUE  QUEUED  DELAYED  RUNNING  WAITING  FAILED  CHANGED  OLDEST DUE            PAUSED
       1       0        0        0        0       0        2027-01-04T11:00:00Z  false
```

Pause a queue with `--queue mail`, and the default queue, the one without a name, with `--default`. The column `PAUSED` is about the queue, so it says `false` here: it is the flow that is paused. `workflow pauses` lists all of them. `QUEUED` counts runs that are due and wait for a worker. A run that is to start later is under `DELAYED`. A pause stays until somebody lifts it, also over restarts and deploys. Time limits go on meanwhile: those of waits, the `Until` of a retry, and the [`Timeout`](https://pkg.go.dev/github.com/ubgo/workflow#Timeout) of a whole run. A call whose `Until` passed fails with no other try. A run whose `Timeout` passed is cancelled when the pause is lifted, and a cancelled run cannot be reset.

The schedules of a paused flow go on, and all their runs start when the pause is lifted. One schedule is paused with `workflow schedule report nightly pause`, and `workflow trigger report nightly` starts its run now. See [Schedules and limits](../concepts/schedules-and-limits.md#change-a-schedule-while-it-runs).

## Move a run to another version

Order 3 came in while the flow was paused. It is pinned to version 1, and has done nothing yet. Maria wants it on the new code:

<!-- snippet: examples/operations/output.txt#move -->
```text
$ workflow versions
FLOW   PIN  RUNS  SERVED  OLDEST DUE
order  1    1     true    2027-01-04T11:00:00Z
$ workflow move r_8666683506aacd900bbd5a74ac4edf68 2
move: r_8666683506aacd900bbd5a74ac4edf68 is queued
$ workflow versions
FLOW   PIN  RUNS  SERVED  OLDEST DUE
order  2    1     true    2027-01-04T11:00:00Z
```

A run that has saved nothing fits every version. Once it has saved calls, the other version must make the same calls in the same way. Otherwise the run stops as changed. Then move it back and resume it. The version must have a living worker, or the move is refused. For all runs of a flow that did nothing yet there is [`MoveMatching`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.MoveMatching) with `NoRecords`, in Go. It leaves a run that a worker has just then, since that pass is about to save the calls of the old version.

Then she lifts the pause:

<!-- snippet: examples/operations/output.txt#unpause -->
```text
$ workflow unpause --flow order
unpause: flow order
bank: took 5 EUR for order-3
$ workflow queues
QUEUE  QUEUED  DELAYED  RUNNING  WAITING  FAILED  CHANGED  OLDEST DUE  PAUSED
       0       0        0        1        0       0        -           false
```

## Change a limit

The courier rings: one parcel at a time today, please. A limit is set in the code with [`LimitBy`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.LimitBy). Its number can be changed while the app runs. There is no command for it, so it is a line of Go, for example behind a button of your own:

<!-- snippet: examples/operations/main.go#limit -->
```go
if err := eng.SetLimit(ctx, "open-orders", backend.MaxRuns(1)); err != nil {
	return err
}
```

The next order waits in the queue:

<!-- snippet: examples/operations/output.txt#limit -->
```text
$ workflow queues
QUEUE  QUEUED  DELAYED  RUNNING  WAITING  FAILED  CHANGED  OLDEST DUE            PAUSED
       1       0        0        1        0       0        2027-01-04T12:00:00Z  false
```

Runs that already hold a place keep it. `backend.MaxRuns(0)` lets nobody in ([hold one customer](../concepts/schedules-and-limits.md#hold-the-payments-of-one-customer)), and [`backend.NoLimit`](https://pkg.go.dev/github.com/ubgo/workflow/engine/backend#pkg-variables) everybody. **The number stays** after a restart and after a deploy, also when the code says something else, until you set another one. Only a [`MaxOf`](https://pkg.go.dev/github.com/ubgo/workflow/engine#MaxOf) that answers for the key replaces it, at the next run. Write down that you changed it.

## Cancel

<!-- snippet: examples/operations/output.txt#cancel -->
```text
$ workflow cancel --all --flow order --status waiting --dry-run
dry run: 2 runs match, nothing changed
$ workflow cancel --all --flow order --status waiting
2 matched, 2 changed, 0 failed
$ workflow queues
QUEUE  QUEUED  DELAYED  RUNNING  WAITING  FAILED  CHANGED  OLDEST DUE  PAUSED
```

A cancelled run is over. It gives nothing back: what it did stays done, and no later line of the flow runs, also none that would take something back. If something must be taken back, [undo the run](#undo-a-run-that-is-done) afterwards. A run that waits is cancelled at once. For one that a worker executes, cancel is a request: the ctx of its call ends, and the run ends when the call returns. Until then `workflow inspect` and the admin page name the call it waits for. A call that does not listen to its ctx keeps the run, and its key, so give calls a `Timeout` and pass the ctx on.

`--all` needs at least one filter, and takes nothing back. Always look at the dry run. The command asks for page after page until no matching run is left, so it also cancels ten thousand of them; with `--limit 100` it stops after that many and says that more may match. In Go, and over HTTP, one call takes one page: go on with `Next` as the query's `After` until it is empty.

## Undo a run that is done

Two weeks later Alice sends the lamp back. Her run is done. [`undo`](https://pkg.go.dev/github.com/ubgo/workflow/undo) goes through what a run did, newest first, and calls the undo of each action. An action has one when it has two more methods, `CanUndo` and `Undo`. For the bank that is a refund. There is no command for this either:

<!-- snippet: examples/operations/main.go#undo -->
```go
charge, _ := undo.Undoable(bank) // false when the action has no Undo
actions := []undo.Action{charge}

_, err := undo.Plan(ctx, store, lamp, actions)
var not *undo.NotCoveredError
if errors.As(err, &not) {
	fmt.Fprintln(w, "not covered:", not.Keys)
}

// Somebody called the courier about both tries, so pass over them.
done, err := undo.Run(ctx, store, lamp, actions, undo.Skip("a1/courier#0", "courier#0"))
fmt.Fprintln(w, "undone:", done.Undone, "error:", err)
```

<!-- snippet: examples/operations/output.txt#undo -->
```text
-- Alice sends the lamp back
not covered: [a1/courier#0 courier#0]
undone: [charge#0] error: <nil>
bank: gave 40 EUR back for order-1
```

`store` is the store of your app, a [`*sqlstore.Store`](https://pkg.go.dev/github.com/ubgo/workflow/sqlstore#Store). `Plan` changes nothing. It refused, because nobody told it what to do about the courier: the try on Friday may have booked something, and the one on Monday did. **`undo` never does half and calls it done**, but for the work of a `workflow.Run`, which it cannot undo and lists in `Passed`: read that list. You give an undo for each action, or you name what you settled by hand with `Skip`. Take the names from the refusal.

Each undo is saved like a call of its own. If the refund fails, or the process dies, run it again: what is saved as given back is not given back twice. An `Undo` that was cut off is called again, so it has to send its `CallKey`, or the provider pays twice. Undo also works for a cancelled run.

**What comes first.** Let a run that works end by itself, or by a signal it waits for. Cancel it only when you cannot wait: a charge that is between two tries is then never asked again, and nobody knows whether it paid. In a failed or changed run, first [clear up each call](../libraries/undo.md#before-you-undo) of which nobody knows what became. Then cancel the run, unless it is done by now. `undo` does not insist on that cancel. It marks the run, so a colleague who resets it tomorrow is refused, and the goods do not go out for a charge that was refunded. A cancel also frees the key of a run started without [`KeepKey`](https://pkg.go.dev/github.com/ubgo/workflow#KeepKey), so a webhook that repeats could start the order again: stop it first. If your flow should give things back by itself when a later step fails, do not wait for a person: write it into the flow, see [Recovery](../concepts/recovery.md).

## When nothing moves

A run is `queued` and stays there. Ask in this order:

<!-- snippet: examples/operations/output.txt#nodes -->
```text
$ workflow nodes
NODE    SEEN                  FLOWS
desk-1  2027-01-04T13:00:00Z  order[1 2]
$ workflow health
ok: true at 2027-01-04T13:00:00Z
```

1. **Is a worker alive?** `workflow nodes` lists those seen in the last minute, with the flows and versions each one has.
2. **Does one have this version?** `workflow versions` lists the versions that runs still need. `SERVED false` means that nobody has the code: deploy it. Is the flow not in the list of the node at all, somebody forgot to register it, or the worker takes only [other queues](../start/workers.md#queues-and-limits).
3. **Is something paused?** `workflow pauses`.
4. **Is a limit full?** Failed runs give their place back, but runs that wait keep theirs, unless the limit says [`ReleaseWhileWaiting`](../concepts/schedules-and-limits.md#who-holds-a-place). `workflow inspect` and the admin page of the run name the limit, the runs that hold it, and whether the wait can end by itself. In your own tool, ask [`limits.WaitOf`](https://pkg.go.dev/github.com/ubgo/workflow/engine/limits#WaitOf), see below.
5. **Are all slots taken?** `RUNNING` in `workflow queues` is then as large as your slots, and `OLDEST DUE` gets older. Look for calls without a `Timeout`.

This is question 4 in a tool of your own:

<!-- snippet: examples/operator-tool/main.go#holders -->
```go
// holders says why a queued run does not start.
func holders(ctx context.Context, w io.Writer, eng *engine.Engine, ref workflow.RunRef) error {
	wait, err := limits.WaitOf(ctx, eng.Backend(), ref)
	if err != nil {
		return err
	}
	if wait.Key == "" {
		fmt.Fprintln(w, ref.Key, "waits for no limit")
		return nil
	}
	fmt.Fprintf(w, "%s waits for %s, held by %d run(s)\n", ref.Key, wait.Key, wait.Held)
	for _, h := range wait.Holders {
		info, err := eng.Info(ctx, h.Ref)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "  %s: %s, %s\n", info.Labels["month"], h.Status, info.WaitingFor)
	}
	if wait.Forever() {
		fmt.Fprintln(w, "  this does not end by itself")
	}
	return nil
}
```

<!-- snippet: examples/operator-tool/output.txt#holders -->
```text
february waits for account:acme, held by 1 run(s)
  january: waiting, signal approved
```

`workflow health` fails with exit code 1 when the database does not answer. When a deploy left runs without their code it still exits with 0. It lists them only if the process with the admin has registered the flow, and only those of older versions. For a deploy script, read `served` in `workflow versions --json`, which has the newer ones too, as after a rollback. Or let the worker refuse to start with [`StrictStrand`](../start/production.md#a-deploy-and-taking-it-back), which looks at older versions only. What to watch all day is on the page [Production](../start/production.md#what-to-alert-on).

## Pitfalls

- **Changing a row in the database.** The tables of the store belong together. Everything on this page has a command or a function, and those keep them so.
- **A reset without a preview.** It may send a second mail or book a second courier. The preview shows it in the last column.
- **Cancel and start again**, as a habit. The new run does everything again, with new keys. A reset keeps what is done.
- **Pruning by hand to win space.** `workflow prune` deletes finished runs, and with them the answer to "what happened to order 12?". Set [`Retention`](../start/production.md#retention) and forget about it.
- **One token for everybody.** Give each person their own, or the audit names nobody.

## Next

- [The admin page](admin.md): the same from a browser, and who may see and do what.
- [Production](../start/production.md): deploys, retention and alerts.
- [Recovery](../concepts/recovery.md): what a reset does, in detail.
- [Schedules and limits](../concepts/schedules-and-limits.md): when a tick starts a run, and who waits for whom.
