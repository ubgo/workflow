# ubgo/workflow documentation

ubgo/workflow is one Go library for background jobs, delayed jobs, scheduled jobs and long workflows that stop for days and go on. These are the guides of v0.3. They describe what is built, and every Go block in them is copied from a program in [examples/](../examples/) that runs in the tests.

## Learning path

Read these in order. Each builds on the one before it.

| Step | Page | What you can do after it |
|---|---|---|
| 1 | [Quickstart](start/quickstart.md) | Run a job, save its calls in files, and see that a killed run does not repeat what it finished |
| 2 | [Your first flow](start/first-flow.md) | Read any flow: the words, the `workflow.Ctx`, and the nine saved calls |
| 3 | [Flows and calls](concepts/flows-and-calls.md) | Choose between `Do` and `Run`, and write an action a provider can deduplicate |
| 4 | [Decide only on what is saved](concepts/determinism.md) | Keep the one rule every flow follows, and know what guards it |
| 5 | [Errors and retries](concepts/errors-and-retries.md) | Retry a call, mark a definite no, and read every error the library returns |
| 6 | [Waiting](concepts/waiting.md) | Sleep for a week or wait for a person, with nothing held meanwhile |
| 7 | [Branches and child runs](concepts/children.md) | Do several things at once, for two items or for a thousand |
| 8 | [Testing flows](start/testing.md) | Test a flow without waiting for real, and catch mistakes before a deploy |
| 9 | [Changing a flow](concepts/versions.md) | Deploy new code while old runs still wait |
| 10 | [Recovering a failed run](concepts/recovery.md) | Run a failed run again from a call, and undo what was done |

## Other pages

- [Run flows in one process](concepts/inline.md): `RunInline` with the file store, for a script, a command or a small tool.
- [Secrets and encryption](concepts/secrets.md): what is never saved, and what is saved encrypted.

## Guides

- [Writing an action for a payment provider](guides/payment-provider.md): keys, lost replies, a definite no, and refunds, so that nobody pays twice.
- [Moving from v0.2](guides/moving-from-v0.2.md): the same app before and after, the old and the new names, and what behaves differently.

## Pages still to come

The parts they describe are being built. Each page comes with its part.

- Workers and storage: running flows on workers, in memory and on a SQL database; starting runs and sending signals from your app; schedules, queues and limits.
- Operations: watching runs, resuming and resetting them, previews, undoing a finished run, retention.
- Production: what to set up, what to measure and what to alert on.
- The last part of [Moving from v0.2](guides/moving-from-v0.2.md): the change-over on a database that holds runs of v0.2.
