# Known limits

What the library does not do, and the numbers at which it stops. Read it once before you choose it, and again before you go to production. Every line was checked against the code.

## Numbers

| What | Limit | Can you change it |
|---|---|---|
| Calls and waits in the history of a run | 20,000 | [`History`](https://pkg.go.dev/github.com/ubgo/workflow/engine#History), up to 99,999 |
| Size of that history | 32 MB | [`History`](https://pkg.go.dev/github.com/ubgo/workflow/engine#History) |
| Length of a call's id | 128 bytes | no |
| Length of a run's key, and of the id given with [`RunIDOf`](https://pkg.go.dev/github.com/ubgo/workflow#RunIDOf) | 255 bytes | no |
| Length of a label | 128 bytes for the name, 1,000 for the value | no |
| Length of a queue's name, and of a worker's ([`Node`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Node)) | 128 bytes | no |
| Length of a [`Codec`](https://pkg.go.dev/github.com/ubgo/workflow/journal#Codec)'s name, and of the id of its hash key | 128 bytes | no |
| How often a call may be put off with `Snooze` | 100 times | no |
| Crashes while a call runs, until it fails | 5 | [`MaxReclaims`](https://pkg.go.dev/github.com/ubgo/workflow/engine#MaxReclaims) |
| Passes in a row with a write too big for its time, until the run fails | 5 | [`MaxReclaims`](https://pkg.go.dev/github.com/ubgo/workflow/engine#MaxReclaims) |
| Missed ticks started at once by `FireAll` | 32, the rest right after | no |
| How long a kept key is kept, when runs are pruned | 90 days | [`KeptKeys`](https://pkg.go.dev/github.com/ubgo/workflow/engine#KeptKeys) |
| Payloads encrypted with one key | 2^32 | change the key before |

A run that reaches the size of its history fails, and says so. Long before, at 2,000 records or 4 MiB, a line on the run's page warns of it. That page keeps at least its newest 1,000 lines, and at most 2,000. The warning counts the signals too, the limit does not. A flow that lives for months should go on in a fresh history now and then, see [Runs that live for months](../concepts/waiting.md#runs-that-live-for-months).

## A call can happen twice

- **A worker that dies in a call** leaves it open. Nobody knows whether the work happened, so the next worker does it again. Send the [call key](../concepts/flows-and-calls.md#callkey-why-a-call-can-run-twice) to the other side, and it can drop the repeat. When it knows no keys, the work can be done twice.
- **A provider forgets keys**, often after a day. A retry that comes later is a new request there. See [After the provider forgot](../guides/payment-provider.md#after-the-provider-forgot).
- **A reset makes calls again.** Its preview names the calls that did something outside.
- **Work outside a saved call is not protected.** A mail sent from the flow function itself goes out on every pass.

## Calls and time

- **A timeout ends the waiting, not the work.** Go cannot stop a function from outside. An action that ignores its ctx works on after the timeout, and its goroutine stays until it returns. Pass the ctx on to everything that takes one.
- **The timeout of an action counts real time**, also in a test with a fake clock.
- **A long history is slow.** Every pass reads all of it, so each new call costs a little more than the one before. A few hundred calls are no problem. For thousands of items, use [child runs](../concepts/children.md#many-children-spawn).

## Flows

- **The code between calls must decide the same each time.** If it does not, the run stops as `changed`. [Determinism](../concepts/determinism.md) has the rule, and the tools find most mistakes, not all.
- **A branch made with `Go` cannot wait.** No sleep, no signal, no child in it. Use child runs.
- **A `defer` runs at every pause**, not only at the end.
- **No cleanup after a cancel.** A cancelled run ends where it is, and the flow does not run once more to tidy up. When a stop must give something back, use a signal for it, and `Select`.
- **A run with very many children at work ends slowly, or not by itself.** A run that ends also cancels the children it left ([`Detach`](https://pkg.go.dev/github.com/ubgo/workflow#Detach) leaves them alone), all in one write, which must fit into one lease. We measured 10 to 15 seconds for 8,000 children on a busy Postgres, so about 15,000 fit into the default 30 seconds. With more, it depends on how the run ends. *Cancelled by you:* it still ends without help, in parts, some minutes later. *Returns, times out or continues as new while they are at work:* it cannot end, and the log says so. What always helps is to wait for the group before you return, or a longer [`Lease`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Lease). You can also cancel the children first with [`Engine.CancelMatching`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.CancelMatching), which works in pieces; the run then ends with its own result. That call selects by flow, so it also cancels the children that other parents started.
- **`Spawn` starts its children in parts**: 100 at first, up to 500 at a time when that goes fast, and fewer when their inputs together pass 1 MiB. Each part must fit into a third of the lease. The size of the group sets no limit. If a part takes longer, for example one child with an input of many megabytes on a slow line, the log says that the pass lost its lease while it started children, and on Postgres the run fails after [`MaxReclaims`](https://pkg.go.dev/github.com/ubgo/workflow/engine#MaxReclaims) such passes in a row: use a longer `Lease`, or store the input elsewhere and pass a reference.
- **On a line that is very slow for its data, a run can stay stuck.** A run whose result or child's input is too big for the time of its write fails after `MaxReclaims` tries, and says so. Two rare cases are not counted, and are tried again until you act. *Its worker died during a call with a big input:* the claim writes that call again, about 2.7 times the input's size, and when the line got slower meanwhile the log says "claim failed", also for runs claimed together with it. *It starts a child with a big input, and its own saved calls are so big that reading them takes most of the time.* For both, use a longer [`Lease`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Lease), or store the data elsewhere and pass a reference.
- **A group of children cannot be given back as one.** `Compensating` refuses a `Spawn`. Let each child give back its own work when it fails. For children that are done, see [Giving money back](../concepts/giving-back.md#one-refund-fails-and-the-next-one-works). The same goes for two different child flows that run side by side, since both need a `Spawn`.
- **After something was given back, a run only goes forward.** No reset goes back over a refund that the flow linked with `Compensating`. Start a new run. After `undo.Run` too, a reset goes on only when it makes each call anew that was given back, with `NextKey`. Nothing stops a reset after a refund without that link: do not reset such a run.
- **A rehearsal cannot become the real run.** It is a run of its own.

## Failed runs

- **They wait for a person.** Nothing starts a failed or changed run again by itself, and the retention does not delete it. It keeps its key all that time.
- **Old code has to stay.** While runs of an old version wait, their code must be in a worker. After a rollback, runs that the new version started wait until it is back, or until somebody moves them.

## Storage

- **Memory, files, SQLite and Postgres.** Nothing else, and MySQL is refused. You can [write a backend](../layers/backends.md#write-one).
- **Memory keeps nothing** after the process.
- **The file store needs Unix**, wakes nothing by itself, and runs a run in one process at a time.
- **Runs do not move** from one backend to another. Let them finish first.
- **SQLite 3.39 or later**, of June 2022. With `modernc.org/sqlite` take v1.46.1 or later, which brings a newer one.
- **A big value must reach the database in time.** A result is saved within one lease, 30 seconds by default, and less than all of that is left for it. On a slow line, a result of many megabytes does not get in, and the call runs again. The log and the error then name the size and the time. Give the engine a longer [`Lease`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Lease), or save the value elsewhere and return a reference to it. Postgres also ends a transaction that is silent, and it counts the time a statement needs to arrive: `sqlstore` lets a small write be silent for 10 seconds, and a big one longer, never longer than the write may take.
- **Listening on Postgres** needs the pgx driver and one connection of the pool for each engine, and does not work behind a pooler in transaction mode. Without it, workers look once a second. They do so too when the listeners would hold the whole pool: the log then says to raise the maximum of open connections.
- **Postgres in a container has 64 MB of shared memory**, unless you give it more. On a database with very many tables (we saw it with 8,500), Postgres may read the catalogue for `Migrate` with a parallel query, and the connection then kept about 1 MB of that memory until it closed. When the memory is used up, `Migrate` can fail with `could not resize shared memory segment` (53100), and so can other statements: we saw a worker's statement fail that way. Give the container a larger `--shm-size`, or run `Migrate` in a program of its own that ends after it.
- **One busy key goes through one row.** All runs with the same key in [`LimitBy`](../start/workers.md#queues-and-limits) take turns at one row of the database. For very many short runs a second, use more keys, or no limit.
- **A crash can hold up a very wide limit for one lease.** A SQL store gives free places to the waiting runs of a flow 256 at a time, and brings in the next ones as those are let in. If workers die with all 256 just after they took them, the runs behind them wait beside free places until the lease of the dead ends, 30 seconds by default, or until another run of the same limit is let in or ends. Nothing is lost, and a limit with fewer than 256 free places never sees it.
- **Resuming a paused flow or queue costs time for each limit key its runs wait for.** On a SQL store it sends about three statements for each such key. It lets at most 100 of the runs that wait go in one write, and keeps the keys of those locked until that write ends; meanwhile runs of other flows with these keys cannot start or end. With a key for each customer and 10,000 customers waiting, that is about 30,000 statements in 100 writes; we have not timed it. Pausing does not have this cost.
- **A start in your own transaction can meet a deadlock**, as any two transactions on a database can. The library repeats its own transactions. It cannot repeat yours, so run it again.
- **Keep the transaction you start a run in much shorter than the workers' lease** (30 seconds by default). A start with [`SkipWhenFull`](https://pkg.go.dev/github.com/ubgo/workflow#SkipWhenFull) locks its limit until you commit, and a run that has a place there cannot end meanwhile. The run of a dead worker that was next for that limit stays where it is until you commit; claims take the runs behind it. On Postgres a start that makes no run locks nothing. A pause of the flow you started, or of its queue, waits for your commit there, and other starts of that flow or queue then wait for the pause. Each of them keeps a database connection while it waits. When they use up those that a process has for its work, its other starts and the ends of its runs wait too; leases are still renewed. On SQLite every start, also one that makes no run, holds up every worker until you commit, and no lease is renewed meanwhile.
- **On Postgres that transaction must be read committed**, the default. With repeatable read or serializable the start is refused: it would read the limit as it was before.
- **The outbox may deliver a start twice.** One run comes of it, for as long as that run or its kept key is there.
- **The names of limits are saved, and readable.** `sqlstore` and `memory` keep a small row for each key of a [`LimitBy`](https://pkg.go.dev/github.com/ubgo/workflow#Flow.LimitBy) until the last run that named it is pruned, so without a retention they stay for ever. In rare cases one stays after that too: when a run changed its keys, or when two workers pruned the last two runs of a key at the same moment. It is small and limits nothing by itself. A row whose limit was set by a person or by `MaxOf` stays. A key of `sqlstore`'s rate limits stays until a prune after its bucket has drained, up to an hour later, and with no retention for ever too. The keys are readable, also when payloads are encrypted, so use an id and never an email address.
- **Without retention nothing is deleted.** Set [`Retention`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Retention).

## Security

- **Histories saved for the check before a deploy are not encrypted.** Make them in tests, with made-up people.
- **Error texts are saved in plain**, also when payloads are encrypted. See [Secrets](../concepts/secrets.md#error-text-is-saved-in-plain).
- **An old encryption key must stay** as long as a run that was saved with it.

## Tools

- `workflowvet` does not see that the keys of a map were collected into a list and used unsorted. Silence from it is not a proof.
- `workflowtest.Check` sees only the path that the test takes.

## From v0.2

Both versions have the same module path, so a program moves all its flows in one release. Runs, keys and locks of v0.2 are not seen by v0.3. The steps are in [Moving from v0.2](../guides/moving-from-v0.2.md#the-order-of-a-move), with the list of what v0.3 does not have.
