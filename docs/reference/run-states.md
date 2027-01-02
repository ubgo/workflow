# What a run can be

A run is always in one of seven states. This page lists them, with what brings a run in, what brings it out, and what a person may do in each. The type is [`workflow.RunStatus`](https://pkg.go.dev/github.com/ubgo/workflow#RunStatus).

## The states

| State | It means | It goes on when |
|---|---|---|
| `queued` | it is due, and no worker has it yet | a worker takes it |
| `running` | a worker is in the flow function now | the function returns or stops at a wait |
| `waiting` | parked, with nothing held | a time comes, a signal arrives, a child ends, a retry is due |
| `done` | the flow returned a result | never, it is over |
| `failed` | the flow returned an error | a person acts |
| `changed` | the code does not fit what was saved | a person acts, or the right code is there and the run is resumed |
| `cancelled` | it was ended from outside | never, it is over |

```mermaid
stateDiagram-v2
    [*] --> queued
    queued --> running
    running --> waiting
    waiting --> queued: a time, a signal, a child
    running --> done
    running --> failed
    running --> changed
    failed --> queued: reset, resume
    changed --> queued: reset, resume
    done --> queued: reset
```

A cancel leads from every state but `done` to `cancelled`. It is left out of the picture.

A run whose worker died stays `running` until its lease ends. Then another worker takes it over.

## What is allowed

This table is printed by [an example](../../examples/run-states/main.go) that brings a run into each state and tries all five:

<!-- snippet: examples/run-states/output.txt#table -->
```text
          send    cancel  resume  reset   move
queued    yes     yes     no      yes     yes
running   yes     yes     no      no      yes
waiting   yes     yes     no      yes     yes
done      no      no      no      yes     no
failed    yes     yes     yes     yes     yes
changed   yes     yes     yes     yes     yes
cancelled no      no      no      no      no
```

- **send**: give it a signal, with [`workflow.Send`](https://pkg.go.dev/github.com/ubgo/workflow#Send). A signal to a run that is over is refused with [`ErrRunEnded`](https://pkg.go.dev/github.com/ubgo/workflow#ErrRunEnded).
- **cancel**: [`Cancel`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Cancel). A running run is asked to stop, and ends when its worker has seen it, or when the lease ends.
- **resume**: [`Resume`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Resume) lets the function run again over what is saved. A failed call stays failed. A plain job is not resumed, nor a flow that stopped before its first call: nothing is saved to go on from. Reset it from `"~body"`.
- **reset**: [`Reset`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Reset) runs it again from one of its calls. A running run must stop first.
- **move**: [`Move`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Move) gives the run to another version of the flow. The table shows that the state allows it. It is still refused when no worker has that version.

A yes in the reset column has one exception. When the flow gave something back with `Compensating`, such as a refund for a charge, no reset goes back over it. See [Recovering a failed run](../concepts/recovery.md).

## Over, or only stopped

`done` and `cancelled` are over. A key without `KeepKey` is free again, and the retention deletes the run some day.

`failed` and `changed` have stopped, and are not over. Such a run:

- keeps its key, so a new start with the key finds it and makes no second run,
- is never deleted by the retention,
- waits until somebody resumes, resets or cancels it.

A child is the exception. When its parent ends, a failed or changed child is cancelled, unless it was started with [`Detach`](https://pkg.go.dev/github.com/ubgo/workflow#Detach). Such a child is [reset through its parent](../concepts/children.md#a-child-that-takes-too-long). See also [When a child failed](../concepts/children.md#when-a-child-failed).

So look at the failed runs from time to time, and cancel those nobody wants. In Go, [`Ended`](https://pkg.go.dev/github.com/ubgo/workflow/journal#RunStatus.Ended) is true for the first two, and [`Stopped`](https://pkg.go.dev/github.com/ubgo/workflow/journal#RunStatus.Stopped) for all four.

## What of a run can change

| Set with | Kept with the run | After [`Move`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Move), `ContinueAsNew` or a reset |
|---|---|---|
| `Key`, `KeepKey`, `Labels`, `Priority` | yes | the same |
| [`Queue`](https://pkg.go.dev/github.com/ubgo/workflow#Queue), at the start or in `Define` | yes, from the start | the same, also when the new version names another queue. Some worker with that version must serve the old queue |
| `At` | until the first pass | the run is due at once |
| `WithSignal` | as any signal | kept until a wait takes it. A reset hands out again what the waits after its place had taken, unless you say `DropSignals` |
| `Version` | yes, as the pin | `Move` changes it. A new generation takes a newer one only with [`ContinueFrom`](../concepts/versions.md). A reset keeps it |
| `Retry`, `JobRetry`, `Timeout`, `Accepts` in `Define` | no | those of the code that runs it. The time of a `Timeout` starts again at a reset and at a resume, and not at a new generation |
| [`LimitBy`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.LimitBy) | no | the key from the input of this generation, by the code that runs it |

What is not kept with the run comes from the code at each pass. So a deploy that changes a retry policy under the same version changes it for the waiting runs too, from their next pass. A time that is saved already does not move: the next try of a call, and the end of a `Timeout` of a run that waits. So a shorter `Timeout` reaches such a run only when something else wakes it.

A child that starts again, since its parent was reset, is the same run: it stays in its queue, whatever the parent's code says now. Its version is another matter: it starts again on the one that the call names now, which is that of the flow value, or the current one with a `Ref`. A child with another input is a new run.

## One more word: continued

A flow that goes on with a fresh history ends one **generation** and starts the next. An observer sees the old one end as `continued`. The run itself never has this state: it is `queued` for its next generation. See [Runs that live for months](../concepts/waiting.md#runs-that-live-for-months).

## The states of a call

Each saved call in the history has a state too.

| State | It means |
|---|---|
| `running` | the work began. If the worker died, nobody knows whether it happened |
| `retry` | a try failed, the next one has its time |
| `snooze` | the action asked to be called later |
| `waiting` | a sleep, a wait or a child that is not over |
| `done` | the result is saved |
| `failed` | it failed for good. Only a reset makes it again |

## Next

- [The engine](../layers/engine.md): how a run gets from one state to the next.
- [Recovering a failed run](../concepts/recovery.md): resume or reset.
