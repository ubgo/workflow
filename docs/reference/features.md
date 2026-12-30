# Features

What ubgo/workflow does, with the page that explains it and a program that runs. "An example" is a folder in [examples/](../../examples/). Where that cell is a dash, the page is all there is.

What it does not do is in [Known limits](limits.md). Which backend has what is in [Backends](../layers/backends.md#what-each-backend-can-do).

## Flows and calls

| Feature | Page | Example |
|---|---|---|
| A job: one function, run in the background | [Quickstart](../start/quickstart.md#1-a-plain-job) | [quickstart](../../examples/quickstart/main.go) |
| Saved calls: finished work is not repeated | [Quickstart](../start/quickstart.md#2-the-same-function-with-two-saved-calls) | [quickstart](../../examples/quickstart/main.go) |
| Actions with typed input and output | [Flows and calls](../concepts/flows-and-calls.md#write-an-action) | [flows-and-calls](../../examples/flows-and-calls/main.go) |
| A key for each call, so that a provider can drop a repeat | [Flows and calls](../concepts/flows-and-calls.md#callkey-why-a-call-can-run-twice) | [flows-and-calls](../../examples/flows-and-calls/main.go) |
| A stop when the code no longer fits the history | [Determinism](../concepts/determinism.md#when-the-code-no-longer-fits) | [determinism](../../examples/determinism/main.go) |
| Timeouts for a try, a wait and a run | [Flows and calls](../concepts/flows-and-calls.md#timeout) | [flows-and-calls](../../examples/flows-and-calls/main.go) |
| Branches side by side in one run | [Children](../concepts/children.md#two-things-side-by-side-go) | [children](../../examples/children/main.go) |
| A child run | [Children](../concepts/children.md#one-child-call) | [children](../../examples/children/main.go) |
| Many children at once | [Children](../concepts/children.md#many-children-spawn) | [children](../../examples/children/main.go) |
| Hooks around each call | [Flows and calls](../concepts/flows-and-calls.md#hooks-and-observers) | [flows-and-calls](../../examples/flows-and-calls/main.go) |

## Waiting

| Feature | Page | Example |
|---|---|---|
| Sleep for days, with nothing held | [Waiting](../concepts/waiting.md#wait-for-time) | [waiting](../../examples/waiting/main.go) |
| Wait for a person or another system | [Waiting](../concepts/waiting.md#ask-a-person) | [waiting](../../examples/waiting/main.go) |
| A deadline for an answer | [Waiting](../concepts/waiting.md#when-nobody-answers) | [waiting](../../examples/waiting/main.go) |
| The first of several signals | [Waiting](../concepts/waiting.md#the-first-of-several-things) | [waiting](../../examples/waiting/main.go) |
| Check at the start that the workers accept the signals you send | [Production](../start/production.md#when-the-web-server-is-a-program-of-its-own) | [production](../../examples/production/main.go) |
| Ask a running flow and get an answer | [Update](../libraries/update.md) | [update](../../examples/update/main.go) |
| Runs that live for years, in short histories | [Waiting](../concepts/waiting.md#runs-that-live-for-months) | [waiting](../../examples/waiting/main.go) |

## Errors and repair

| Feature | Page | Example |
|---|---|---|
| Retry with a growing delay, a number of tries, a deadline | [Errors and retries](../concepts/errors-and-retries.md#a-call-retries-not-the-flow) | [errors-and-retries](../../examples/errors-and-retries/main.go) |
| A definite no, "try later", "not now" | [Errors and retries](../concepts/errors-and-retries.md#what-an-action-can-answer) | [errors-and-retries](../../examples/errors-and-retries/main.go) |
| Your own error types after a restart | [Errors and retries](../concepts/errors-and-retries.md#decide-on-a-failure) | [errors-and-retries](../../examples/errors-and-retries/main.go) |
| Run a failed run again from a call | [Recovery](../concepts/recovery.md#what-a-reset-does) | [recovery](../../examples/recovery/main.go) |
| See what a reset would do | [The engine](../layers/engine.md#repair-a-failed-run) | [engine](../../examples/engine/main.go) |
| Give things back inside the flow | [Recovery](../concepts/recovery.md#undo-what-was-done) | [recovery](../../examples/recovery/main.go) |
| Undo a run that is over | [Undo](../libraries/undo.md) | [undo](../../examples/undo/main.go) |
| Takeover when a worker dies | [Workers](../start/workers.md#what-happens-at-a-stop-and-at-a-kill) | [workers](../../examples/workers/main.go) |

## Starting and running

| Feature | Page | Example |
|---|---|---|
| Workers on one or many machines | [Workers](../start/workers.md#postgres-and-several-machines) | [workers](../../examples/workers/main.go) |
| Schedules in a time zone | [Schedules and limits](../concepts/schedules-and-limits.md) | [schedules-and-limits](../../examples/schedules-and-limits/main.go) |
| One run for one key | [Workers](../start/workers.md#start-a-run-from-your-app) | [workers](../../examples/workers/main.go) |
| Start in your own transaction | [Workers](../start/workers.md#start-a-run-from-your-app) | [workers](../../examples/workers/main.go) |
| Queues, and how many runs at once for each key | [Schedules and limits](../concepts/schedules-and-limits.md) | [schedules-and-limits](../../examples/schedules-and-limits/main.go) |
| Requests per second to another service | [Rate limits](../libraries/ratelimit.md) | [ratelimit](../../examples/ratelimit/main.go) |
| No start without a source | [Guard](../libraries/guard.md) | [guard](../../examples/guard/main.go) |
| Run in your process, with no server | [Inline](../concepts/inline.md) | [inline](../../examples/inline/main.go) |
| A tool that keeps its runs in files | [Without an engine](../layers/without-an-engine.md) | [without-an-engine](../../examples/without-an-engine/main.go) |
| A rehearsal that changes nothing outside | [Inline](../concepts/inline.md#a-rehearsal) | [inline](../../examples/inline/main.go) |
| A backend of your own | [Backends](../layers/backends.md#write-one) | [backends](../../examples/backends/onefile.go) |

## Changing code

| Feature | Page | Example |
|---|---|---|
| Old runs finish on the old code | [Versions](../concepts/versions.md#a-new-version) | [versions](../../examples/versions/main.go) |
| One function for old and new runs | [Versions](../concepts/versions.md#one-body-for-old-and-new-runs) | [versions](../../examples/versions/main.go) |
| A check of saved histories before a deploy | [Testing](../start/testing.md#the-check-before-a-deploy) | [testing](../../examples/testing/main.go) |
| New runs move to a new version in steps | [Production](../start/production.md#a-deploy-and-taking-it-back) | [operator-tool](../../examples/operator-tool/main.go) |
| `workflowvet`, which reads your code | [workflowvet](../start/workflowvet.md) | [workflowvet](../../examples/workflowvet) |

## Testing

| Feature | Page | Example |
|---|---|---|
| Thirty days in a millisecond | [Testing](../start/testing.md#run-it-in-a-test) | [testing](../../examples/testing/main_test.go) |
| A kill in the middle of a call | [Testing](../start/testing.md#kill-it-in-the-middle) | [testing](../../examples/testing/main_test.go) |
| Find decisions that are not saved | [Testing](../start/testing.md#check-the-flow-not-only-its-result) | [testing](../../examples/testing/main_test.go) |
| Suites for a store or a backend | [Backends](../layers/backends.md#write-one) | [backends](../../examples/backends/suite_test.go) |

## Watching and securing

| Feature | Page | Example |
|---|---|---|
| Be told of each change | [The engine](../layers/engine.md#what-it-does-with-one-order) | [engine](../../examples/engine/main.go) |
| List and repair runs from code | [The engine](../layers/engine.md#which-method-for-which-question) | [engine](../../examples/engine/main.go) |
| A web page and a JSON API for runs | [The admin page](../guides/admin.md) | [admin](../../examples/admin/main.go) |
| Each team sees only its own runs | [The admin page](../guides/admin.md#say-who-it-is-and-what-they-may-do) | [admin](../../examples/admin/main.go) |
| A record of who changed what | [The admin page](../guides/admin.md#who-changed-what) | [admin](../../examples/admin/main.go) |
| Who holds a full limit, from code | [Operations](../guides/operations.md) | [operator-tool](../../examples/operator-tool/main.go) |
| The same from a terminal | [Operations](../guides/operations.md) | [operations](../../examples/operations/main.go) |
| Traces and metrics | [Observability](../guides/observability.md#numbers) | [observability](../../examples/observability/main.go) |
| Failures in an error tracker | [Observability](../guides/observability.md#a-message-for-each-run-that-stopped) | [observability](../../examples/observability/main.go) |
| Runs kept for reports after they are pruned | [Observability](../guides/observability.md#a-history-that-stays) | [observability](../../examples/observability/main.go) |
| Secrets that are never saved | [Secrets](../concepts/secrets.md#mark-the-type) | [secrets](../../examples/secrets/main.go) |
| Encrypted payloads | [Secrets](../concepts/secrets.md#encrypt-the-payloads) | [secrets](../../examples/secrets/main.go) |
