# Changelog

All notable changes to `github.com/ubgo/workflow` and its modules are documented here. Before v1, a patch release adds and corrects, and a minor release may remove a name or change a table and then has an "Upgrade" heading. Every module is tagged on its own: `vX.Y.Z` for the root module, `<module>/vX.Y.Z` (for example `sqlstore/v0.3.0`) for the others.

## [Unreleased]

### Added

- `update`: `Ask` works on an engine that encrypts its payloads: it opens the answer with the codec of the engine. A program without the codec or the key is told before anything is sent. It got a decode error after the flow had acted. `Engine.OpenPayload` and `history.Host.OpenPayload` open a payload of a history.
- `journal`: `CallName` and `ItemName` make the names of a call and of a Spawn's item as a refused reset and package `undo` write them.
- `journal`: `Stretch.SentKey` and `View.SentKey` give the key that a call was sent under, in an earlier attempt and in the current one.
- `ReadOnlyAction`, `NoEffectAction` and `Secret` name the methods `ReadOnly`, `NoEffect` and `WorkflowSecret`, which the package already looked for. The package doc has a list of what a type can say of itself.
- `journal.LeaseJudge`: what a `Journal` is too on a host whose leases end. The pass asks it before each action. It was a private interface, and a wrong method turned the check off in silence.
- `engine`: a worker warns when runs of its flows are due and need a key its codec lacks, once for each flow and key until that is over, and `Engine.Lacked` lists such runs for an alert. Its answer is `Partial` when it stopped at a bound, as sqlstore does in a flow whose due, delayed and running runs have more than 200 different priorities. Before, a run under a key no worker had waited for ever, and nothing said so. For a backend it is the ability `CapNeeds` with the interface `NeedLister`; one without it is not asked. No table changes.
- `engine`: `Engine.CheckSends` tells a program that has only a `Ref` of a flow, such as a web server, when it starts, that no living worker accepts a signal it sends. Before, such a signal was saved with the run and never taken, and nothing said so.
- `engine/backend`: `ServedVersion.Accepts` has the signals a worker's body accepts, and `VersionCount.ForWorkers` counts the runs that wait for a worker. No table changes.
- `engine/backend`: a backend sets `Claimed.NoLimits` on a run that never named a limit key, and the engine then asks for no `Admit`. One that does not set it is asked for every run, as before.
- `engine/backend`: `FlowVersionOp.Mode` and `FlowVersions.Mode` are a `VersionMode`, `ModeFleet` or `ModeSet`, and no longer a string.
- `journal`: `NeedCodec`, `NeedHash`, `NeedSeal` and `HashKeyID` make and read the names of the keys that a run needs.
- `engine/backend`: `As[Limiter](be, CapLimits)` gives a backend as the interface of an ability, or `ErrUnsupported` when it does not have it.
- `engine/backend`: the rules that every backend applies alike are functions now: `LiveNode`, `FleetVersion`, `FlowVersions.VersionFor`, `RampShare`, `ContinueFrom`, `LogVersion`, `Needs`, `Opens` and `ReservedLimit`. `memory` and `sqlstore` call them; a backend of your own need not copy them.
- `journal.EventLine.Code` says what a line of the library on a run's page is about, and `journal.ChangedCallError` names the call that the code no longer makes as it was saved.
- `admin`: a call says in words what its status leaves out, such as "may have happened twice": `Call.Doubt`, and `doubt` in the JSON.
- `workflowvet` advises on a `Go` branch whose `Future` is thrown away: its error is lost, and the run ends done.
- `engine/backend`: `UpTo` is the rule for a count of 0 or below: a method that reads or changes up to n things then does nothing. `memory` and `sqlstore` call it, and `engine/backendtest` has cases for it.
- `journal`: `ErrTooSlow` is in the error of a write that was too big for the time it had while the database answered others. `sqlstore` returns it on Postgres when it saves a result of 1 MiB or more, or starts a child with such an input, never in an outage or after a wait for a lock.
- `journal`: `LiveTx` is an optional ability of a `Tx`: it tells which of many runs have not ended. A run that ends then reads only the children it has to cancel. Without it each child is read, as before.

- `ErrUnsaved`: the work was done and its result could not be saved. Its code is `unsaved`.
- `engine/backend`: `DamagedError` names the rows that a call could not read: the runs of `Query` and `CancelMatching`, and the schedules of `ListSchedules`.

### Changed

- `sqlstore` on Postgres: a run's id may have 255 characters, as `RunIDOf` says. The columns took 64: an inline run with a longer id could not be saved, and one with an id of 43 to 64 could not be undone, since the undo run's id is longer. The outbox takes a key of 255 characters too, where it took 191. `Migrate` widens the columns of tables made before, without a rewrite of the tables.
- `engine`: the name given to `Node`, the target of `Pause` and the key of `SetLimit` are checked before anything is written: `ErrMisuse` for a name of more than 128 bytes, and for one with a zero byte or that is not UTF-8. Postgres refused them with an error of its own, and SQLite kept them. The limit key may have any length.
- `sqlstore`, `engine`: a child whose parent's row cannot be read ran its finished work again at the end of each lease, since its end could not be saved. A claim passes over such a child now, a minute at a time, and logs both runs. The engine sends its settle once and logs an error.
- `sqlstore`: each worker counts the runs of each version when it starts and every five minutes, and read the row of each run that has not ended for it. The counts come from an index alone now, which has two more columns.
- `sqlstore`, `lib/ratelimit`: `Buckets` and `MemoryBuckets` refuse a cost that is below zero or infinite, as `Limit` does, and `MemoryBuckets` a cost or a level that is not a number. A negative cost gave away units that others had taken.
- `engine/history`: a run that cannot be read stops `WriteLive` no longer. It writes the histories of the others and returns their count with a `*backend.DamagedError`.
- `sqlstore`: one run that cannot be read, such as one of a newer release, ended every list and every bulk cancel that came to it. `Engine.Query` returns the others with a `*backend.DamagedError`, and `Engine.CancelMatching` cancels the others and returns it with the count. `admin`, its page and `cli` show and change the others and say how many cannot be read (`Damaged`), and the log names them. The reconciler of `recorder` copies the others.
- `sqlstore` on Postgres: a claim no longer fails while an app's own transaction holds a limit (`StartTx` with `SkipWhenFull`, or `SettleTx`) and a cancelled run was offered a slot of it when its worker died. Every claim of every worker failed until the app committed.
- `sqlstore` on Postgres: starts lock the limits with `SkipWhenFull` in the order every other write has, and the admission of a cancelled child locks its parent before its limits. Two transactions could wait for each other, and Postgres then ended one of them, the app's own at times.
- `sqlstore`: one run that cannot be read stopped `Engine.MoveMatching` for the others, the end of a dead worker's cancelled run for the children beside it, and the check that warns of full limits. `MoveMatching` moves the others and returns a `*backend.DamagedError` with the count. The healthy children are cancelled, and the run above them ends once the other can be read.
- `sqlstore`: the row of one flow that cannot be read stopped every claim of a worker, for its other flows too. That flow is logged and left out, and claimed again once its row can be read.
- `sqlstore/outbox`: `Write` refuses an input with a marked secret inside an interface (`ErrSecret`) or with text that is not UTF-8 (`ErrMisuse`), as `Start` does. It wrote the secret into the table in plain JSON, and other text than it was given.
- `sqlstore/outbox`: the entries of a trigger wait their turn beside those of `Write`. They went before all of them. Create the triggers again to get it.
- `sqlstore`, `lib/ratelimit`: `Take` of a bucket store refuses a cost above the capacity, with `sqlstore.ErrInvalid` or `ErrMisuse`. It answered a wait after which there was no room either. `ratelimit.Limit` refused such a cost before.
- A call, a job or a flow whose result does not encode is not permanent any more: `IsPermanent` is false and `errors.Is(err, ErrUnsaved)` is true. A flow that read it as a refusal could give money back for work that was done. The same error comes for a result that the codec refuses, and for one that was too big to reach the store. No other try follows, as before; after a refusal of the codec the policy still decides.
- `Labels` with a name over 128 bytes or a value over 1,000, `Queue` with a name over 128 bytes, and either one or a limit key with text that is not UTF-8 or has a zero byte: `ErrMisuse`, on every backend. Such a start worked in memory and on SQLite, and failed on Postgres with an error of the database.
- A `RetryPolicy` with a delay and neither `Attempts` nor `Until` is refused with `ErrMisuse`, by `Define` and by the call that has it, and so is a field below 0. It meant one try, in silence. The zero policy is no retry, as before. `Schedule` refuses a `Jitter` below 0 and a `MisfirePolicy` that does not exist.
- `sqlrecorder`: a run of any size gets into the archive table (`WithArchiveTable`): its calls are copied inside the database, about 1 MiB or 5000 calls a transaction, and the last transaction takes the run out of the history and shows it in the archive. A prune that dies leaves the run whole on one side, and the next one goes on. There are two more tables, `archive_calls` and `archive_left`, and three more columns in `archive`: run `Migrate`, or `Schema` and `Upgrades` in your pipeline, before you prune, and do not prune with the version before beside it. `Archived` still reads the rows it wrote. Without that table, or with a `Retention.Archive`, a run too big for one write timeout is still not pruned.
- `sqlrecorder`: a write of more than 1 MiB that took longer than 10 seconds to send was cut by Postgres at each try and never got in, whatever `WithWriteTimeout` said. It has the write timeout now.
- `sqlstore/outbox`: `Write` refuses a key that no start may have, with `ErrMisuse`: an empty one, one with a space or a `#`, one over 255 bytes. It kept such an entry, which was then relayed for ever and never started. `outbox.Key("")` counted as no key at all, so an order sent twice became two runs. On Postgres a key or a queue of more than 191 characters is `ErrInvalid` before the database refuses it, so your transaction goes on.
- `sqlstore`, `sqlstore/outbox`, `admin`, `sentry`: what no call returns goes to `slog.Default` unless you give a logger; `nil` discards it. It was dropped in silence, a start that keeps failing too. `recorder` logs a write that failed there, unless `WithOnError` is given.
- `sqlrecorder`: a prune whose write timeout ended on a run says in its error what helps if that comes at every prune: more time, with `WithWriteTimeout`.
- `engine/backend`: `ClaimRequest.Holds` is a `func(need string) bool`, and no longer a list; `Opens` takes it. In a backend of your own, ask it for each of the `Needs` of a run.
- `sqlstore`: `Store` no longer has the field `Store.Store` and the methods `Create`, `Cancel` and `Resume` of `journal.Store`, which skipped the lock order and the limits. Use the same methods of `Store.Backend()`.
- `sqlstore`: `Buckets.Take`, `Reserve` and `Observe` take no time any more. They never used it: a bucket leaks by the database's clock.
- `sqlstore`, `sqlstore/outbox`: an option with a value that cannot be used (a nil clock, a poll interval of zero, a negative number of attempts) is `ErrInvalid` from `Open`, `New` or `NewRelay`. Some were ignored. `outbox.RelayOption` is now a `func(*Relay) error`.
- Docs: `Progress` says when its value is seen: when the run waits or ends, not in the middle of a call. The code did this before too.
- `sqlstore`: a job of a plain flow takes about 15 statements in its transactions in place of 26. No table changes.
- `StartOrigin` returns the public type `Origin`. It returned a type of an internal package. Its methods `FromLibrary` and `Dry` are the same.
- `Go`, `Sleep` and `ContinueAsNew` take no options any more: `GoOption`, `SleepOption` and `ContinueOption` had no member and are gone. No call changes.
- `journal`: `Lease.After` says which of two leases of a run was given later.
- The suites for who writes a store moved from `workflowtest` to the new package `journal/journaltest`: `workflowtest.FlowSuite` -> `journaltest.FlowSuite`, and in the same way `JournalSuite`, `InteractSuite`, `KillSuite`, `Harness`, `Hosted`, `Operated`, `Work`, `InteractEnv` and `InteractSeedEnv`. `workflowtest` keeps what tests a flow.
- `workflowtest.Requires` takes a `journal.Features`. Its second names for features are gone: `workflowtest.Feature` -> `journal.Feature`, `workflowtest.Features` -> `journal.Features`, and in the same way `Durable`, `MultiNode`, `Schedules`, `ScheduleZones`, `InstantWake`, `TxStart` and `RunHistory`.
- `filestore.Store` has the methods of `journal.InlineStore`, `Close` and `Runs`, and no more. `Create`, `Cancel`, `Resume` and `Forget` came with a store it wraps and went past the lock file of a run. To cancel a run, take it with `Begin` as an operator and end it with `Settle`.
- `filestore`: `Runs` takes a `ctx`, which ends its wait for the folder.
- A `Start` that fails with `ErrKeyConflict` returns the handle of the run that has the key, as it does with `ErrExists`.
- A `Start` with `WithSignal` whose key's run ends before the signal reaches it starts a new run with the signal, unless the key is kept. It returned `ErrRunEnded`.
- `admin`: a queue counts a run that is to start later in `Queue.Delayed`, no longer in `Queued`, and `OldestDue` is that of a run that is due. The queues page and `workflow queues` have a column for it.
- `engine`: `PauseSchedule(ctx, flow, name)` pauses a schedule and `ResumeSchedule(ctx, flow, name)`, which is new, lets it go on. Before, `PauseSchedule` with `false` meant resume. In a backend of your own, `Scheduler.PauseSchedule` is now `SetSchedulePaused`.
- `engine`: `Log(w)` is gone. `Logger(slog.New(slog.NewJSONHandler(w, nil)))` does the same.
- `engine`: without `Logger` the log lines go to `slog.Default`, as those of the stores do. They went to stderr as JSON; `Logger(slog.New(slog.NewJSONHandler(os.Stderr, nil)))` keeps that.
- `engine/backend`: `NodeInfo.Flows` is gone. `NodeInfo.Versions(flow)` gives the versions, and `Bodies` says more of each. A `Heartbeat` reads `Bodies` alone.
- `engine`, `memory`: a nil option is passed over, as in `engine/history` and `engine/versions`. `memory.Option` is an interface now; the options are made as before.
- The log line about unserved runs counts the runs that the metric `workflow.runs.unserved` counts: failed and changed runs are left out.
- `recorder`, `admin`: an option says With, as in the packages beside them: `recorder.WithClock`, `WithBuffer`, `WithOutputs`, `WithInputs`, `WithEvents`, `WithRedactor` (was `Redact`), `WithOnError`, and of the reconciler `WithEvery`, `WithPageSize`, `WithPages`, `WithOnlyFlow`, `WithRetention` (was `Retain`); `admin.WithQueueScan` and `WithNodesWithin`.
- `admin`: the type `Pausing` is `PauseState`, and `SetVersion` is `VersionChangeRequest`. The JSON is the same.
- `admin`: `Admin.PauseSchedule` only pauses, and the new `Admin.ResumeSchedule` lets the schedule go on. One method did both, with a `bool` that said which.
- `lib/ratelimit`: the function `Take` that a flow calls is `Hold`, and the method `Limit.Wait`, which never waited, is `Limit.TryTake`. A run under way goes on: the ids of its saved calls are the same. `Option` is a `func(*Limit)`.
- `cron`: the readers that a schedule never used moved to `x/cronext`, a new module of experiments: `ParseExtended`, `ParseSeconds`, `ParseYear`, `Hash`, `Fields`, `FieldsOf`, `DescribeSeconds` and `Parser`. `Extended` is `cronext.ParseExtended`. `cron.Describe` reads what `cron.Parse` reads; `cronext.Describe` also reads L, W and #.
- `undo`: `UndoPlan` is `Preview`.
- `filestore` and `workflowtest.WriteHistory` make files that only their user can read (0600, folders 0700), since they hold real inputs and results. What is there already keeps its mode.
- `journal/journaltest`: `Hosted.Skip` is a map of a case's name to the reason, and `FlowSuite` fails for a name that is no case. It was a function.
- Renamed: `journal.SpawnRequest.DropTaken` -> `DropSignals`, `journal.Of` -> `journal.ChangeOf`.
- `journal.ForwardError`: `Why` is a list of `journal.Blocker` and `Ways` a list of `journal.Way`, no longer of strings. `Text` has the same words. `Way.Reset` is the reset that a way offers, and `Runs` are the runs that the words name.
- `engine/backendtest`: a backend must read the clock that `Harness.New` is given, and `Suite` fails one that does not, so a backend whose time comes only from its server cannot run the suite. `Harness.RealClock` is gone. `TakeBack` takes the backend itself, on the real clock.
- `recorder`: `Ahead` and `CallAhead` are not exported any more. `MergeRun` and `MergeCall` apply them and say their rules.
- `recorder`: `Store.PutRun` and `MergeRun` take a `RunWrite`: the `Run`, its `Kind` (`FromNotice` or `FromCopy`) and `Wrote`, which was a field of `Run`. A store of your own changes the type of the argument and passes it on to `MergeRun`. Before, a write was a copy when its `Copied` was set. The rows are the same. A run that `sqlrecorder` archives, or that you write as JSON, no longer has the field `Wrote`, which was always empty there.
- `memory.Features` and `sqlstore.Features` are functions, no longer variables: write `memory.Features()`. A caller that changed the list changed it for every backend of the program.
- `engine/backendtest`: `Suite` fails for a name in `Harness.Skip` that is no case. It passed it over, so a skip stayed after its case was renamed.
- `engine`: `MoveMatching` to the version that its filter names is `ErrMisuse`. The runs moved matched again, so a loop until it returns 0 never ended.
- `engine`: `CancelMatching` with a `Limit` below 0 is `ErrMisuse`. It cancelled every run that matched. 0 still means all. In a backend `Query` and `CancelMatching` with such a `Limit` list and cancel none.
- `history.WriteLive` writes its files for the user who runs it alone (0600, in a directory with 0700): they hold real inputs and results. A directory or a file that is there keeps its mode, so delete an old directory once.

- `journal.RunState` has its fields in embedded groups, such as `StateIdentity` and `StateAttempt`, which say what a reset clears. `st.Run` and what is saved stay the same; a literal of a `RunState` names the groups.
- A run that goes on with `ContinueAsNew` on an engine with `Retention` remembers a `DeliveryID` as long as the history of the generation whose wait took the signal. It kept every id for its whole life, so each write of a run that lives for months grew with every signal and every end of a child. The same id sent after that is a new signal. No table changes, and saved runs are read as before.
- `engine`: a worker counts as running for at least three times `Poll`, whatever `LiveWithin` says. An idle worker shows only at its polls that it runs, so with a `Poll` near `LiveWithin` or above it a flow's current version went back and forth between two values. `versions.SetCurrent` and `Engine.Move` go by `LiveWithin` too, and no longer by one minute.
- `cron`: `Parse` refuses a number with a sign, such as `+5 * * * *`, `*/+5 * * * *` or `0--0 * * * *`. It read `+5` as 5. Write the number alone.

### Removed

- `engine/backend`: `ServedVersion.Priority`. No option gives a flow a priority of its own, so it was always 0. A start still names one with `Priority`.
- `RunInfo.Attempts`, `RunInfo.Kept` and `RunInfo.ChangedAt`, with the type `RunAttempt`: nothing ever filled them. `history.Read` has the attempts, the kept signals and why a run changed.
- `journal.Schemer`, which nothing asked for, and `journal.Record.Beat` and `journal.ReplayEnd.Status`, which nothing set, and `journal.PayloadError`, which no codec was ever given.

### Fixed

- A call that waited for its next try while a new release took back `Keyed`, `ReadOnly` or `NoEffect` of its action was saved with the old promise. A charge could then stand as a call that only read: `undo.Run` passed it by and no reset named it. A promise counts now only when the code of every try made it, and a try that got no answer under one that was taken back may have acted.
- A plain job that ended because its workers died, its call was misused or its body ended its own goroutine showed 0 tries. It shows how many ended, as after an error (`View.BodyTries`).
- `Handle.Final`, `update.Ask` and `RunInline` with a clock that can be set return why their ctx ended (`context.Cause`), as `Handle.Result` does. They returned `context.Canceled`.
- An action that charged, then ran another flow and returned its refusal as it was, looked as if nothing had been done: `IsPermanent` was true in the flow, which could then pay another way. It is false now, unless the action puts `Permanent` around that error itself, only reads or has no effect.
- `undo.Run` said "pass an undo for each" also of a call whose undo was passed and of which nobody knows whether it happened. Each reason says its own way out now: pass the undo action, reset the run so that a call with a key asks again, or look at the provider and name the call in `undo.Skip`.
- A plain job that charged under its key and was then refused at the next thing with `Permanent` counted as one that did nothing: `IsPermanent` was true, and a reset sent a new key and charged a second time. The no of a body that read its key more than once, started a run or sent a signal is no clear no any more. The key stays.
- `undo`, `journal`: an action without a key whose first try got no reply and whose second try worked may have done it twice. When the flow gave back the one that it knew of, the run said that nothing stands, and `undo.Run` passed the call by. The run's error names it now, and `undo` asks a person. The same holds for a plain job (`journal.Stretch.BodyTwice`, `View.BodyTwice`).
- A `Do` or `Run` made again after a reset, when its `Timeout` was over already, did not say that an earlier attempt had done it.
- `workflow.IsPermanent` was true for a run whose child had ended done and left something that it could not give back: a child charged card A, was refused the refund, paid with card B, and its caller gave B back. `undo` knew of A, and whoever ran the order heard that nothing was left and took the money another way. Each child tells at its end what a give-back of its `Call` does not speak for (`ChildEnd.Untold`), by the rule that `undo` goes by, and the error names it: "not given back: pay#0/card-a#0". It is false too for a `Call` whose `Timeout` passed and that was given back, since the child may have gone on after that, and true now where the child of a `Call` or `Spawn` gave everything back itself.
- After the history of an old generation was pruned, a run said "not given back" of what that generation had given back, and `undo` refused it. The line that stays says so now (`PrunedStretch.NothingLeft`).
- `sqlstore/outbox`: an entry whose start failed with a text that Postgres does not store, such as one cut off in the middle of a letter, was tried first at every poll, and no entry behind it was relayed. Such bytes are saved as U+FFFD, and the failure counts whatever its text is. `OnDead` hears of the error as it was.
- `sqlstore/outbox`: a panic in code of the app that a start runs, or in `OnDead` or `OnDropped`, ended the process, again after each restart. It is a failed start of that entry now, and one in the two functions is logged.
- `sqlstore`: on Postgres a claim that met the run of a dead worker could wait for a limit whose row an app's open transaction held, and took no other run meanwhile. It leaves that run for a later claim.
- `sqlstore`: on a SQLite database that was analyzed, a list of runs by a rare status could read every run of the store: 6.5 seconds for the failed ones beside 300,000 that had ended. A list by status or flow reads the runs asked for alone.
- `sqlstore`, `memory`: a limit key was saved for ever. The prune deletes it with the last run that named it. A limit that a person or a `MaxOf` set stays.
- `sqlstore`: `CancelMatching` with `Statuses` could cancel a run that somebody had resumed or reset after it was found and before it was cancelled. It judges the status again under the lock of the run, as `memory` did. `engine/backendtest` has a case for it.
- `undo.Run` could give money back twice when a child ended late: an attempt charged and still had a child running, a reset came, the next attempt gave the charge back, and then that child ended. Its end hid the refund from `undo`. The history of a run (`View.Past`) has one part for each attempt in each generation now, and a late end goes into the part it belongs to. A reset plan names the charges of an earlier generation also after such an end, and a pass is no longer told of work of another generation that only has the same number.
- `undo.Run` could give money back twice when two callers had given back: a child could not give its charge back and ended done, its caller gave the call back and then failed, and the caller above gave back all that the failed call had left. The nearer give-back hid the one above. The same happened when the child ended done and told its caller in its result what it could not give back. `undo` asks a person now in both cases.
- `undo`: a flow that refunded after a `Call` had failed for it, by its `Timeout` for example, may have refunded all that the child did, also when the child had ended done after a refused refund of its own. `undo.Run` gave that charge back once more; it asks a person now.
- `engine`: a big `Spawn` starts its children in parts of 100 to 500, as many as the store writes in little time, and no longer always 100: 100,000 children took twice as long to start as in parts of 500.
- `engine`: `Retention` deleted 10,000 runs every five minutes and no more, so with above 33 finished runs a second for each worker the tables grew for ever, and nothing said so. A worker that left old runs behind goes on after ten seconds, and warns once when it stays behind for five minutes.
- `undo` gave money back twice after `Retention` or `Engine.Prune`: a failed run stays for ever, its undo was deleted after the retention, and nothing else knew that the charge was given back. An undo stays now as long as the run it belongs to (`journal.BeginRequest.UndoOf`, `RunState.UndoOf`, `View.UndoOf`, `backend.NewRun.UndoOf`), and `undo.Plan` says of each effect whether it is undone (`PlannedEffect.Undone`). `sqlstore` has a new column `undo_of` with an index; a backend of your own must keep such a run, and `engine/backendtest` has a case for it.
- `undo`, `update`, `sqlstore/outbox`: saved bytes that lack a field marked `workflow:"required"` are an error there too, before anything is done with them. Undo gave its action a zero, `Ask` returned one, and a relay started a run with one.
- After a reset, a call whose input the codec could not seal said nothing of what the attempt before had done: with an error marked permanent the flow heard that nothing had happened. It hears now that an earlier attempt did it. When the flow gave that work back, `undo.Run` gave it back once more: it asks a person now, and does nothing by itself. The same for a `Call` that was too late to start.
- `workflow.Compensating`, `undo`: a `Call` that gives something back counts once its child ends done, also when the child found the money back already and changed nothing. Such a give-back did not count: the run's error said "not given back", `undo.Run` gave the money back once more, and a reset went back over it. `journal.Record.MayHaveGivenBack` has the rule.
- `undo`: `Skip` with a name that the run does not have is refused with `workflow.ErrMisuse` and the names there are. It was passed over in silence, and a charge that somebody had given back by hand under a wrong name was given back a second time.
- `undo`: a charge made again by a reset under the same key is one payment with two calls on the run page, and `Skip` takes the name of either. It knew only the newer one and gave the money back again.
- `update`: `Ask` goes on waiting when a reset ended a reply that had not answered yet. It returned `ErrNoReply` at once and said the run had answered.
- Two `LimitBy` of one flow whose keys come out the same are one limit now, with the smaller maximum. `memory` counted such a run twice, and with `sqlstore` a worker could take a run and refuse it again and again until another run ended.
- `memory`: a query for a label with an empty value also found the runs without that label, and `CancelMatching` cancelled them. `sqlstore` was right.
- `memory`: a run that was moved to another version between its claim and its admission kept a free slot from the runs of that version. A change of a flow's version that was refused made the flow, in fleet mode. The first start with `SkipWhenFull` saved no maximum, as `sqlstore` does.
- `undo.Run` paid money back twice after this: a child charged, a reset started it again, it was refused before it came to the charge, and the parent refunded because the error said "not given back: charge#0". Undo refuses now, with `ErrNotCovered`, and a person decides. The same after a child whose own refund was refused. It also refuses when a child was refused its old charge, charged another card and ended done, and the parent then refunded: undo took both for given back. And it refuses over a charge that a run left below a child that failed, also when that run ended done, and over the charge of an older attempt when the last one was refused without asking for it: the refund of the caller may have been for these, or not.
- The plan of a reset with `NextKey` says which attempt did the call when the newest attempt never came to it, and names a charge that stands under an older key as well. The plan named the attempt that made the call first, also when that one got a no, and was silent of a done charge that a later attempt asked for at another place.
- The plan of a reset names a call of a child that has no key and is known done in an older attempt, when nobody knows what the newest attempt's try did. The plan said only that nobody knows.
- The plan of a reset names each child that a call left behind and what of it stands: a `Call` or one item of a `Spawn` whose child `NextKey` has replaced since, and one that a later attempt made with another input, in the run itself and in every run below it. The plan told of the new child only.
- `cron.Describe` called a step that does not divide its field a period: `*/45 * * * *` was "Every 45 minutes", and it fires at minutes 0 and 45. It lists the values now, for minutes, hours and months, and a step wider than its range is the one value it fires at.
- A schedule that was changed while a worker started its tick kept the next time of its old definition: one changed from once a year to every 5 minutes did nothing for a year. It ticks as changed now. For the author of a backend: `Scheduler.Advance` takes the row as `FireDue` returned it, and compares `ScheduleRow.Writes`, which each `PutSchedule` that writes raises. `sqlstore` has a column for it in its first schema.
- A run that was moved to another version between its claim and its admission waited for a limit key of the version it had left. It is given back and waits for none. `backend.Admission.Pin` is the version of the claim.
- A refund that a flow makes after a reset now counts for the charge of the attempt before, when the charge was asked for again under the same key and refused. `undo.Run` gave that money back a second time, the error of the run said that the charge was not given back, and the list of a refused reset showed it as standing. It also counts for a `Run` and for a child that was refused. Where two older tries could be meant, undo refuses and a person decides.
- `IsPermanent` is false for the error of a `Call`, of `Result` and of `RunInline` when the run did other work that stands, or may, and was not given back. A child that charged and was then refused a parcel told its parent "permanent", and a parent that pays another way on that paid twice. The text says what is left, "not given back: charge#0", `Code` has "partial" in place of "permanent", and no `RetryPolicy` starts such a run again. The same holds for several errors in one (`errors.Join`, two `%w`): a refusal does not speak for a failed call or run beside it whose work stands or may, and `Permanent` around such an error of a run counts for nothing. `errors.Is` finds the child's own error as before. A call counts as work unless it is `ReadOnly` or its action has no effect. The end of a child that an earlier build of v0.3 saved does not say what it left, and counts as one that left something: `journal.ChildEnd.NothingLeft` is new.
- The plan of a reset did not say when an older attempt had done a call that the reset makes again without a key, or under a new one. Each such call has a note now, with what happens to it.
- The plan of a reset with `NextKey` of a child said that nobody knows whether a charge happened, when an older try under the same key was done. It says that it is done.
- In a run that gives something back, `NextKey` was allowed for a refund that an older attempt had done and a later one was refused. It is refused with `ErrMisuse`.
- A refund that a plain job had done was forgotten after a later refusal under its key: when the next version made the refund in a saved call, it went out again under another key. The run stops as `changed`, as it does without the refusal.
- A `journal.ForwardError` offered to resume a run when a compensation above it had closed that way, and left `DropSignals` out of the reset it offered after a refused start of a child.
- A clock set back could hide that a run above gave something back after it started a child, so that the child could be reset alone.
- The plan of a reset said nothing of what stands in a later generation of a run, or of a child, that had started again from its first generation and stopped there. It names those calls now, and for a child also what an older attempt did that the newest one never came to.
- A `Keyed` action that never reads `CallKey`, since it is safe to repeat without it, did its work, lost the reply and was refused in its next try. The flow heard a definite no. The call may have happened now, and `IsPermanent` is false.
- `workflowtest.Answers` refuses a value that `Send` refuses, such as a secret or a string that is not valid UTF-8.
- A plain job that charged under its key and lost the reply, and then returned `Permanent` before it read the key, was reset under a new key and could charge a second time. The no of a try that did not read `CallKey` now counts for that try alone: the key stays, the job is not a definite no for its parent, and `NextKey` is refused for it in a run that gives something back.
- The same happened with a `Do` whose action is `Keyed`: a try sent the charge and lost the reply, and the next one said `Permanent` before it read `CallKey`. The reset sent the charge again under a new key, and the flow heard a definite no. Now the call may have happened, `IsPermanent` is false, and the key stays. `IsPermanent` is false too when an attempt before a reset did the call, or may have (code `partial`), also for a call without a key. A try that a crash cut off, or that ran out of its time, counts as one that used the key. `journal.Record` has `KeyUse` for it, and undo refuses such a call.
- A reset gave a call a new key after a definite no, also when an older attempt had done the work under the old key and the provider had only forgotten it. The call could then do its work twice. It keeps the key now, for a child that starts again and for the body of a plain job too, and the plan has a line that says so. `NextKey` still gives a new one.
- The plan of a reset, its notes and its questions left out what an older attempt did when a later one made the same call without a key, or under another key, or was refused. Only a later try under the same key speaks for an older one now (`journal.Stand.Reached`).
- `Wait` with a `Timeout` below 0, and `Select` with an `OnTimeout` of 0 or less, take a signal that was kept in the very moment of the look. They ended as timed out though it was there.
- Docs: `ContinueAsNew` cancels the children that are still at work, unless they have `Detach`. A failed run does not count for `SkipIfRunning`. The time of a `Timeout` on `Define` starts with the run, so a wait in a queue counts. An old hash key is needed as long as `KeptKeys` keeps the keys of deleted runs.
- `engine`: a worker prunes and makes its reports beside its loop, no longer in it. A slow store held up its claims, schedules and heartbeats for up to two minutes. The first round comes at a random time within the first minute and not after five, so workers of one deploy do not prune at one moment, and a worker that lives for a few minutes prunes too.
- `engine`: after a claim that only ended runs asked to cancel, or runs whose worker died too often, a worker looks again at once. It waited a poll each time.
- `engine/history`: `All` leaves out a generation that the retention pruned, as its doc said. It showed one with no calls, as if it had done nothing. `admin`: such a generation has `Past.Pruned`, `pruned` in the JSON.
- `engine`: under an encrypting codec `Info` gave the sealed bytes of `RunInfo.Progress`. It opens them now, as `Result` does; without the key `Progress` is nil and the log says so.
- `journal`, `engine/backend`: a run keeps the name of the codec that wrote its progress (`ProgressCodec`), as it does for each other payload, and a `View` also has the one of its start input (`StartCodec`).
- `recorder`: a copied run named the codec of its newest generation's input beside the start input.
- `sqlstore`: a run with tens of thousands of children that had all ended could not end itself: it read each of them, and that took longer than a lease. It asks only for the live ones now, and `Cancel` too.
- `engine`: a schedule of every second that was paused for long made the engine look at each tick it had missed.
- `memory` and `sqlstore`: `Prune` leaves a run that an operator holds.
- `sqlstore`: a claim sent a statement for each priority, queue and version that only ended runs had, for as long as they were kept. It meets only runs that can be claimed now. The claim index changed: make a database that an earlier commit of v0.3 made anew.
- `sqlstore`: on Postgres an open transaction that had started a run held up, once somebody paused that flow, the starts of every flow. A pause waits only for the starts it covers, and only those wait for it.
- `sqlstore`: a pause on Postgres could meet a deadlock with the end or the cancel of a tree of runs, and be sent again. It locks its runs in the order those writes do, and so does `MoveMatching`.
- `sqlstore`: two runs that each went on under the limit key the other held could meet a deadlock, which Postgres ended and the store repeated.
- `engine`: a run whose result, or whose child's input, is too big to reach the store within a lease was tried for ever. After `MaxReclaims` such passes in a row it fails, and the error names the size, the time and what to do. An outage of the database does not count. A backend says it with the new `journal.ErrTooSlow`. `Spawn` starts children with big inputs in smaller parts, of about 1 MiB, so many of them on a slow line do not hold up the start.
- `NextKey` with `~body` is taken whichever of the two words the reset starts from. `NextKey` of a `Spawn` that started no child is refused with `ErrMisuse`; it did nothing, in silence. The plan of a reset no longer gives a signal named `timeout` to a `Select` with an `OnTimeout`: the call saves `~timeout` for it now.
- `sqlstore`: a value of more than 1 MiB that took longer than 10 seconds to reach Postgres could not be saved, however long the lease was: the write was cut, sent again from its start, and cut again. A big write now has more time, up to what the write may take. One that still fails names its size and how long it took.
- A reset, and a parent that starts a child again, look at what the body of a child's later generation did. A child that continued as new and gave the money back in its body, without a saved call, could give it back twice after a reset.
- The preview of a reset names the signal that a wait really takes: the oldest of all its cases, and each signal for one wait only.
- The preview of a reset lists an effect of an older attempt with an unknown outcome also when a later attempt made the same call with another input, and says the attempt: `charge#0 of attempt 1`. It leaves out what a later attempt settled.
- `NextKey` can name a `Do` that only an earlier attempt of the run made. It was `ErrNotFound`, and the next attempt sent the old key.
- A way on in a `journal.ForwardError` keeps `DropSignals` of the refused reset.
- `Timeout` with a time below 0 waited for ever. It is over at once now, as for `Sleep` and `OnTimeout`: the wait or the call fails with `ErrTimeout`, and nothing is called or started. `Timeout(0)` still means never. On `Define`, and as the window of `Misfire`, a time below 0 is refused with `ErrMisuse`.
- `errors.Is` in a flow finds `ErrRunEnded`, `ErrSkipped`, `ErrUnknownSignal`, `ErrUnsupported`, `ErrWaiting` and `ErrPinned` in the error of a saved call. Before, a flow that sent a signal to a run that had ended could not tell.
- `Event` saves an error in its `Attrs` as its text, not as `{}`, and a duration as `1m30s`, not as a number.
- An engine logs a warning when a `Go` branch failed and the flow never called `Get` on its `Future`. The run ends as before.
- `codec.Encrypted` binds a payload to the flow's name too, so that it does not open in a run of another flow with the same key.
- `workflowtest.Check` holds a run that failed to its own calls too, up to its end. It passed a flow that gives money back in the order of a Go map, and in production such a run stops as `changed` after a crash, with half of it given back. `Replay` and `ReplayDir` are as before: new code may do something else about a failure.
- `cron`: a step near the highest `int`, as in `5/9223372036854775807`, wrapped and fired at more minutes than the first.
- `sqlstore`: a schedule keeps its time zone. `time.FixedZone("CET", 3600)` came back as the zone CET, which has summer time, a zone without a name came back as UTC, and a worker without a zone database read `Europe/Berlin` as one hour east all year. The ticks came at the wrong hour, and nothing said so. `workflow.Schedule` now refuses `time.Local` and a zone without a name with `ErrMisuse`, and a zone a worker does not know is an error of that schedule. For a backend of your own there is `backend.Zone`.
- `sqlstore`: a schedule whose row cannot be read stops no other. It is logged, and `Engine.Schedules` returns the others with a `*backend.DamagedError` that names it; `admin` and `workflow schedules` show both. The row of a worker that cannot be read no longer stops the claims of its flow.
- `sqlstore`: two transactions of an app that start a run under one key at once: the second one gets `ErrExists` and the run, as from `Start`, and no longer the duplicate key error of Postgres.
- `sqlstore`: with a schema and a table prefix that are long together, the name of the wake channel was too long for Postgres, and every start failed. It is cut now.
- `sqlstore`: when a run that had started many others died, and another call started one of its children again in the same moment, that child could wait for ever.
- `sqlstore/outbox`: a relay whose claim failed in the middle kept the entries it had taken until the lease ended. It gives them back at once.
- `sqlstore/outbox`: on Postgres a claim could lease more entries than its batch, under a plan that reads the first ones once for each row. A relay whose write fails gives the rest of its batch back at once, and a write to a database that does not answer ends after 5 seconds, so `Stop` does too.
- `sqlstore`: one free slot of a limit could be offered to more than one waiting run on Postgres, under the same kind of plan. No limit was passed: the others were refused and waited again.
- `sqlstore`: on Postgres a prune could delete a child while its parent stayed, when another write held a second child at that moment. A later start of that parent then failed with "was pruned".
- `sqlstore`: a prune that took the latest run of a key with thousands of ended runs read all of them again for each other run of that key in the same step. A run that had to stay in that prune could lose its key, so that `Get` by the key did not find it.
- `filestore`: a call that waits for another process ends with its ctx. It waited without end when that process was stopped in the middle of a write. The store forgets the files of a run at rest, and removes the files a crash left in the middle of a write.
- `sqlstore/outbox`: on SQLite the `Create` of a trigger whose `Ops` lost an operation left the old trigger of that operation, which went on starting runs, and `Drop` left it too. Both name all three now, so run the new `Create` once. A `KeyColumn` with empty text gives a run without that key; its entry failed for ever. On Postgres the trigger finds the outbox table on the `search_path` of the session that ran `Create`, whatever the writer's is.
- `sqlstore/pgxtx`: when the context of `Run` ended between two statements, a failed start could not be taken back, and the app's commit started a run it had been told it had not.
- A schedule with `FireOnce` that found more than 32 ticks on time made a run for each 32. It makes one, as it says. The docs of `MisfirePolicy` say that `FireOnce` folds ticks on time too.
- `undo`: a call that a reset made again under a new key (`NextKey`) is a second effect, and `Run` gives back both. It refused both before, though the history says which key each was sent under.
- `update`: `Ask` returns `ErrNoReply` for a run that ends just before the request reaches it. It returned `ErrRunEnded` alone.
- `cron`: `Describe` reads `*/1` in a day or month field as `*`. It said "every 1st day of the month".
- Docs: what `RunInfo.Tick` is for a run of `FireOnce` (the newest tick) and of `TriggerSchedule` (the moment of the call), and that the runs of `FireAll` go on side by side, in no order.
- `RunInfo.WaitingFor` of a call whose policy has only `Until` says `retry 2` and no longer `retry 2 of 0`.
- Docs: a signal that comes after the timeout of its `Wait` is kept and `Send` returns nil, but no wait reads it. `Wait`, `Send` and the page on waiting show the way: a second `Wait` with `Timeout(-1)` before you pay back. The texts of the statuses, `RunError`, `KeepKey`, `LimitBy`, `Ref`, `Start` and `Detach` say what they left out.
- Docs: `KeptKeys` counts from the end of the run, not from its prune, as the code always did. With a `Retention` that is as long, or longer, a key goes with its run.
- The engine asks the backend's clock again when it fails for a moment at the end of a pass, as it sends the end itself again. Before, the end of a finished job was not saved, and the job ran a second time.
- `engine`: `Idle` waits a little before each new look while the backend is down. It asked again without a pause and filled the log. When its ctx ends and the worker was never started, the error says so.
- `engine`: `Worker.Register` and `Worker.Schedule` take all they are given or nothing. After an error the flows in front of the bad one stayed registered, and the corrected call failed with "registered twice".
- The log line about stranded runs no longer names a metric `workflow.runs.stranded`, which nothing makes.
- `Engine.PutSchedule` refuses a schedule that could not tick: one with no flow, no name, an unknown misfire policy or the zone `time.Local`, and an input that the flow's body, when it is registered there, cannot read. It was saved, and each tick then failed.
- `Wait` of a run returns the cause of its ctx also when ctx ends in the middle of a read. It returned the error of the store.
- `engine`: the context of a pass is cancelled when the pass is over. A worker kept one in memory for every pass it ran, until it stopped.
- `memory.WithClock(nil)` keeps the wall clock. The first call panicked.
- `engine`: `Clock(nil)` and `Codec(nil)` keep the default, and a nil function in `Observe`, `InterceptStart`, `MaxOf` or `HeldOutside` is skipped. Before, the first start or the first worker panicked, and with `Observe(nil)` no run ever began.
- `engine`: the check for runs that wait for a limit their own parent holds looks at every full limit, 100 in a round of five minutes. It never came to those behind the first 100. A round of it takes one lease at most, so a slow store no longer keeps a worker from its runs and schedules for minutes.
- A start interceptor that panicked at a tick of a schedule, before it called `next`, lost that tick: it counted as refused. The tick is tried again now, and the log says so. A refusal, by an error or by not calling `next`, still starts nothing.
- On a backend with schedules and no limits, the run of a schedule never ran: it was given back every thirty seconds. `memory` and `sqlstore` have limits, so only a backend of your own was hit. The backend suite has a case for it.
- A worker claims the runs under every key its codec has. Before, it claimed those under the hash key now in use alone: after a change of the hash key, as the docs describe it, no worker took the runs that were queued or waiting, and a run that was given back for a missing key was never taken again. A codec of your own that has more than one key must implement `journal.KeyHolder`.
- A tick of a schedule whose codec or backend panicked, on an engine with a start interceptor, was taken as fired: no run, and nothing in the log. It is tried again now, as without an interceptor.
- After a reset, a `Spawn` whose last input alone could not be read by its flow had already started the other children before the parent stopped as `changed`. Now none starts, as without a reset.
- A pass that starts a big group and finds that another worker has its run says so in the log. It did so only when its own lease ran out.
- `memory`: `Live` with a count below 0 answers an empty list, as sqlstore does. It panicked.
- A child started with `Call` or `Spawn` through its flow value goes to the flow's own queue (`Queue` on `Define`), as a `Start` does and as a child named by a `Ref` did. It went to the default queue `""`, where a worker that serves only the flow's queue never took it, so the parent waited for ever. After the upgrade a worker must serve the flow's queue. Children that are saved already keep the queue they have.
- A run started, called or spawned through a `Ref` that names a `Version` goes to the queue that version declares, and is refused with `ErrUnsupported` when a limit of that version has `SkipWhenFull`, both as with a `Ref` that names none. The queue was lost, and `SkipWhenFull` was ignored. For a backend of your own: `backend.NewRun.FlowDefaults` asks for it, and the suite case `create/a-ref-of-a-version-takes-its-defaults` checks it.
- `sqlstore/outbox`: a key given with `outbox.Key` is free again once its run has ended, as with `Start`; the new `outbox.KeepKey` keeps it. The outbox kept every key, so the second nightly job of one key and input started nothing, and nobody was told. An entry that starts no run is now logged as a warning, or told to the new `outbox.WithOnDropped`. An entry the relay delivers twice still makes one run: the run's id comes from the entry. The table has a new column, `keep_key`.
- `history.WriteLive` no longer counts a run as written that was pruned before it was read.
- `memory`: a claim no longer panics on a run whose key hash scheme it does not know. It treats it as sqlstore does.
- `workflow cancel --all` and `workflow resume --all` stopped after 50 runs and did not say so. They go on to the last matching run, or to `--limit`. `admin.Bulk.Next` says where a call of `CancelMatching` or `ResumeMatching` stopped, and the bulk routes take it as `after`.
- `workflowvet`: a `//workflowvet:` mark could also silence the same line of another file in the package, when the two file names had the same length and a certain mix of letters. It covers its own file only.
- A refused reset that had `KeepDone` offered "reset from X" without it. Followed as it read, that was refused again, or it started a done child a second time. The offer now says "reset from X with KeepDone".
- `journal.PlanReset` without a way to read other runs returns `ErrMisuse` for a run that has a parent or ever had a child. It panicked when an older attempt had children.
- `cron`: an expression that asks for a 29 February on one weekday, such as `0 0 29 2 */7` or `0 0 * 2 MON#5`, fires. That day comes back after up to 40 years; the search ended after 9 and said that the schedule never fires.
- `Engine.PlanReset` and `journal.PlanReset` refuse what the reset would refuse, with the same error: a cancelled run, a child whose parent took its end, and on the engine also a running run and a done run whose key another run has. Before, they showed a plan, or offered a way on, that `Reset` then refused. The admin page shows no reset form for a cancelled run.
- `RunInline`: a `Spawn` with an item whose input the child cannot read stops the run as changed before the body of any other item runs, as on the engine. Before, the items in front of it ran first. After a reset, when that item is the last one, the others still run first.
- `memory`: a key a run needs that is listed twice counts once when waiting runs are grouped, as in `sqlstore`.
- `versions.Ramp` with a share of 0 leaves no version of a ramp in the setting and in its log. It saved the version it was given, so a page could show a ramp that had ended. A version below 0 is refused there too.
- `memory`: `MoveMatching` and `Waiters` with a count below 0 do nothing. They took every run and every key. `Prune` with 0 or below deletes no old generation and no kept key.
- `memory`, `sqlstore`: `FireDue` with a count below 0 returns no schedule. It returned all that were due.
- `history.WriteLive` on a backend that shows no history says so when there is no run too. It returned 0 and no error.
- `memory`: a pass of `RunInline` on a run that an operator had held could be ended by a `Cancel` while it still ran, five minutes after the operator came. The lease of the operator ends with it now.
- `versions`: the refusal of a version that nobody serves says that no running worker serves it, not "in the last minute": the `LiveWithin` of the workers decides. It is made without a second read.

## [0.3.0, every module] - not released yet

Version 0.3 is a new library under the old name. A job, a schedule and a long workflow are now one thing: a Go function given to `workflow.Define`, whose saved calls (`Do`, `Run`, `Go`, `Call`, `Spawn`, `Sleep`, `Wait`, `Select`, `Event`) are kept when they are finished. A run that was stopped by a crash, a deploy or a wait goes on from there. The [README](README.md) shows it in one page.

### Upgrade

Read this before you change the version, also if you use one small part only.

- **The API is new.** Code written for v0.2 does not compile. [Moving from v0.2](docs/guides/moving-from-v0.2.md) shows the same app before and after, and names what replaces each old name.
- **One app, one release.** Both versions have the same module path, so a program holds one of them. All its workflows move together.
- **The tables are new, and nothing is copied.** `sqlstore` makes tables of its own beside the old ones and never touches those. v0.3 does not see the runs, keys, locks and limits of v0.2. Stop starting work on v0.2, let it finish what it has, then start on v0.3. An old and a new worker do not share work. Work that waits for days can be [handed over](docs/guides/handing-over-from-v0.2.md).
- **To go back**, deploy the old version again. Its tables are as they were. Runs started on v0.3 stay there until v0.3 runs again.
- **`sqlstore` needs Go 1.25.** The root module still needs 1.24.
- **To stay on v0.2**, ask for it by name, with the modules you use: `go get github.com/ubgo/workflow@v0.2 github.com/ubgo/workflow/sqlstore@v0.2`. A plain `go get -u` takes v0.3, and the same command brings you back.
- **There is no MySQL, Redis or Hatchet.** The modules `redis` and `hatchet` get no v0.3, and their last versions do not compile with this root module. An app that needs one of them stays on v0.2, or moves to Postgres: [Leaving Hatchet](docs/guides/leaving-hatchet.md).

### Added

- Flows as typed functions: input, result, signals and child runs are checked by the compiler.
- `workflow.RunInline` with `filestore`: a flow that keeps its results in a folder, for scripts and command line tools.
- `engine`: workers, leases, schedules, limits, versions, and the calls an operator needs. A failed run can be run again from the call you choose, after a preview of what that repeats.
- `engine/backend`: the interface a new storage technology implements. `engine/history` reads the saved history of runs, `engine/limits` says who holds a full limit, and `engine/versions` sets which version new runs get.
- `undo`: a plan for giving back what a run did, and the runs that do it.
- `update`: a request to a running flow that gets an answer.
- `codec`: what is saved can be encrypted, with keys that rotate.
- `lib`, a new module: `ratelimit` for outside APIs, `guard` for who may start what.
- `workflowvet`, a new module: finds mistakes in flows, and changed types that would break waiting runs, before a deploy.
- `workflowtest`: `Check` finds code that decides differently the second time, `Replay` tries new code on saved runs.

### Changed

- `admin`, `cli`, `otel`, `sentry`, `recorder`, `recorder/sqlrecorder` and `sqlstore/outbox` keep their paths and have a new API.
- `recorder/sqlrecorder` writes to new tables, `recorder_…` in place of `wf_rec_…`. It still runs on SQLite, Postgres and MySQL. The history that v0.2 recorded stays in the old tables, and the new code does not read it.
- `cron` and `clock` keep their paths. The readers of `cron` that a schedule does not take are in `x/cronext`.
- A run that failed keeps its key and waits until somebody runs it again or cancels it.

### Removed

These have no home in v0.3. [What v0.3 does not have](docs/guides/moving-from-v0.2.md#what-v03-does-not-have) says what to do instead.

- Parts of the old core: job chains, closures, the data store of a run, signals that are not kept, virtual objects, partitions, datasets and lineage, endpoint disable stores, forcing a run to an end, editing or moving a delayed run, worker balancing and recycling, and schedules bound to an environment or to one process.
- Packages: `batch`, `events`, `middleware`, `httprun`, `push`, `failover`, `hybrid`, `regional`, `cutover`, `dsl`, `schedexport`.
- Modules: `redis` and `hatchet`.

### Known limits

They are on [one page](docs/reference/limits.md). The ones that surprise people: a call can run twice when a process dies inside it, so send its key to your provider; and code between saved calls must decide the same every time.

## v0.2 and v0.1

Their entries are in the [changelog of the branch `release/v0.2`](https://github.com/ubgo/workflow/blob/release/v0.2/CHANGELOG.md), where v0.2 lives.
