# ubgo/workflow documentation

ubgo/workflow is one Go library for background jobs, delayed jobs, scheduled jobs and long workflows that stop for days and go on. These are the guides of v0.3. They describe what is built, and every Go block in them is copied from a program in [examples/](../examples/) that runs in the tests, but for one piece of v0.2 code, which says so.

## Learning path

Read these in order. Each builds on the one before it.

| Step | Page | What you can do after it |
|---|---|---|
| 1 | [Quickstart](start/quickstart.md) | Run a job, save its calls in files, and see that a killed run does not repeat what it finished |
| 2 | [Your first flow](start/first-flow.md) | Read any flow: the words, the `workflow.Ctx`, and the nine saved calls |
| 3 | [Workers and storage](start/workers.md) | Start runs from your app, let workers finish them on SQLite or Postgres, and know what a stop and a kill do |
| 4 | [Flows and calls](concepts/flows-and-calls.md) | Choose between `Do` and `Run`, and write an action a provider can deduplicate |
| 5 | [Decide only on what is saved](concepts/determinism.md) | Keep the one rule every flow follows, and know what guards it |
| 6 | [Errors and retries](concepts/errors-and-retries.md) | Retry a call, mark a definite no, and read every error the library returns |
| 7 | [Waiting](concepts/waiting.md) | Sleep for a week or wait for a person, with nothing held meanwhile |
| 8 | [Branches and child runs](concepts/children.md) | Do several things at once, for two items or for a thousand |
| 9 | [Testing flows](start/testing.md) | Test a flow without waiting for real, and catch mistakes before a deploy |
| 10 | [Changing a flow](concepts/versions.md) | Deploy new code while old runs still wait |
| 11 | [Recovering a failed run](concepts/recovery.md) | Run a failed run again from a call, and know which key it sends |
| 12 | [Production](start/production.md) | Go from one process to several, take a deploy back, and know what to alert on |

## Other pages

- [Giving money back and asking again](concepts/giving-back.md): refunds inside a flow, and which settings of a payment go together.
- [Run flows in one process](concepts/inline.md): `RunInline` with the file store, for a script, a command or a small tool.
- [Schedules and limits](concepts/schedules-and-limits.md): which ticks start a run, and which runs may go on at once.
- [workflowvet](start/workflowvet.md): what the tool finds in your source, what it cannot see, and how to run it in CI.
- [Secrets and encryption](concepts/secrets.md): what is never saved, and what is saved encrypted.

## Guides

- [Writing an action for a payment provider](guides/payment-provider.md): keys, lost replies, a definite no, and refunds, so that nobody pays twice.
- [Operations](guides/operations.md): find a run that stopped, and resume, reset, move, cancel or undo it.
- [The admin page](guides/admin.md): put the web page into your app, say who may see and change which run, and read what it shows.
- [Watch your flows](guides/observability.md): numbers and traces with OpenTelemetry, a message in Sentry for each run that stopped, and a history that stays after a run is pruned.
- [Moving from v0.2](guides/moving-from-v0.2.md): the same app before and after, the old and the new names, what behaves differently, and the change-over on a database.
- [Handing over work that waits](guides/handing-over-from-v0.2.md): give reminders and waits of days from v0.2 to v0.3, with the time they have left, and take them back.
- [Leaving Hatchet](guides/leaving-hatchet.md): move an app on the Hatchet driver of v0.2 to its own Postgres.

## Layers

- [The engine](layers/engine.md): what it does with a run, its settings, and which method answers which question.
- [Backends](layers/backends.md): memory, SQLite and Postgres, what each can do, and how to write one.
- [Without an engine](layers/without-an-engine.md): the same flows in a small tool that keeps its runs in a folder.

## Libraries

- [Rate limits](libraries/ratelimit.md): call another service no faster than it allows.
- [Guard](libraries/guard.md): refuse a start that does not say where it comes from.
- [Undo](libraries/undo.md): take back what a finished run did.
- [Update](libraries/update.md): ask a running flow, and get an answer.

## Reference

- [Features](reference/features.md): each feature with its page and a program that runs.
- [What a run can be](reference/run-states.md): the seven states, and what is allowed in each.
- [Errors](reference/errors.md): every error you can compare with, where it comes from, and what to do.
- [Benchmarks](reference/benchmarks.md): how fast it is beside v0.2.8 and River, and where River is faster.
- [Known limits](reference/limits.md): what the library does not do, and the numbers at which it stops.
- [Upgrading](reference/upgrading.md): what a release may change, and how to take it.
