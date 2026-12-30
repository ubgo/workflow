// Package sqlstore is the durable SQL driver of workflow.Client: every run,
// step result, wait, sleep, schedule, signal and lease is a row, so a
// restart or a dead worker loses nothing. It runs on SQLite (durable on one
// machine), Postgres and MySQL (many workers on many machines over one
// database), through database/sql and github.com/ubgo/sqlb.
//
//	db, _ := driversqlite.Open("app.db")      // or driverpgx.Open(dsn)
//	c, _ := sqlstore.New(db, sqlb.SQLiteDialect{})
//	_ = c.Migrate(ctx)                         // explicit, sqlb auto mode; Start never migrates
//	_ = c.Register(wf)
//	_ = c.Start(ctx)                           // nothing runs before this
//
// # Capabilities
//
// Every capability, each proven by the workflowtest conformance suite on
// SQLite, Postgres and MySQL 8: CapDurable, CapDelayedStart, CapWaitForEvent,
// CapDurableSleep, CapConcurrencyKey, CapRateLimit, CapIdempotencyKey,
// CapCron, CapCancel, CapRunFinished, CapRetryJitter and CapRetryDelay
// (retry delays are computed in Go by workflow.RetryPolicy.NextDelay;
// WithJitterSource pins the draws in tests), CapCronZone (declared crons
// run in Workflow.CronLocation, schedules in Schedule.Location) and
// CapMisfireSkip, CapMisfireFireOnce and CapMisfireFireAll, and the queue,
// retry, admin, pause, schedule and drain capabilities (CapQueue,
// CapQueueOverride, CapJobRetry, CapRetryUntil, CapRetryMaxErrors,
// CapDiscard, CapDiscardExhausted, CapQueueLimitGlobal, CapDrainReport,
// CapSlotCost (Step.Slots counted against WithWorkers; an attempt waits for
// its slots after its claim, its lease renewed meanwhile),
// CapRunQuery, CapRetryRun, CapDeleteRun, CapCancelAll,
// CapPauseWorkflow, CapPauseQueue, CapSchedulePause, CapScheduleWhen,
// CapScheduleWindow, CapTickEvents, CapScheduleList, CapDrain), and
// CapRunStates, CapChain and CapWorkerScale, and CapOverlapSkip,
// CapScheduleTrigger, CapScheduleHistory, CapEnqueueOnly, CapErrorHistory,
// CapShutdownRequeue and CapForceRun, and CapTenant, CapResult,
// CapDueQuery, CapNodeIdentity, CapSnooze, CapHeartbeat, CapRunTimeout,
// CapKeyFIFO, CapCronSeconds, CapScheduleActive, CapScheduleKeep and
// CapTickTime (see Run facts and schedules below), and CapHoldClaims
// (this client alone stops claiming; nothing is stored). CapClosure is not declared: a
// Go function cannot be stored, so it could not survive the restart this
// driver exists for, and workflow.EnqueueClosure refuses the client with
// an UnsupportedError; register a workflow instead. Keys are Go functions
// (workflow.KeyFunc); an expression key (KeyExpr) is refused at Start with
// an UnsupportedError, because SQL has no engine expression language.
//
// # How work moves
//
//   - Enqueue writes a run row. A run with RunAt in the future is
//     "scheduled" until the dispatcher sees its time come.
//   - Admission moves a pending run to active and writes a row per step. A
//     workflow with a concurrency or rate policy admits under its lock row
//     (a row-level lock on Postgres and MySQL, the single writer on
//     SQLite), so the bucket counts a decision reads hold until it commits.
//   - Workers claim ready steps: FOR UPDATE SKIP LOCKED on Postgres and
//     MySQL, a single conditional UPDATE on SQLite. A claim is a lease
//     renewed every third of WithLease; a step whose lease expires (its
//     worker died) is claimed again by any client, so a step runs at least
//     once. A client that stops hands its running steps back at once. An
//     attempt taken over more than WithMaxReclaims times (default 5) is not
//     run again: it fails with an error wrapping ErrAbandoned that names
//     how many workers abandoned it, and the retry policy then applies as
//     for any failure (a retry starts with a fresh count), so a step that
//     kills every worker it lands on cannot loop through the cluster.
//   - Every transaction that changes a run's steps first updates the run
//     row, which serialises them per run on every engine.
//   - Retries follow workflow.EffectiveRetries; a failed attempt's step
//     becomes ready again after the backoff. A step that fails for good
//     marks the run failing, OnFailure runs once with the failing step's
//     input (under a lease, so a crash reruns it on another client: at
//     least once), then the run is failed.
//   - Sleeps and wait deadlines are due times in the steps table. Signals
//     are rows; a run takes only signals stored after its enqueue (its
//     signal floor), and the consumeds table's primary key means one run
//     never takes one signal twice. Signals no unfinished run can take are
//     pruned. A wait with WaitSpec.OwnRun stores the run's address
//     (workflow.RunKey) as its key (CapWaitOwnRun). PendingSignals and
//     TakeSignal (workflow.RunSignalReader, for workflow.OnSignals) read
//     the same rows: the run's addressed signals above its floor without a
//     consumed row, and a take inserts that row under the run's row lock,
//     so a take and a wait's delivery never both win.
//   - Cron schedules (declared and Client.Schedule) are rows with their
//     next fire time, parsed with cron.Parse or WithCronParser (every
//     client of one database must use the same parser). A tick is fired
//     by moving the schedule's next fire time on from the value read and
//     inserting the (schedule, fire time) row, in one transaction: the
//     client that wins enqueues the run, any other fails and enqueues
//     nothing, so a tick runs once across any number of clients. Under
//     the default misfire policy a tick missed while no client ran fires
//     once on return and older missed ticks are not replayed; a
//     workflow.Misfire on the schedule or workflow (stored in
//     <prefix>schedule_misfires) fires what Misfire.Due picks instead:
//     nothing late (MisfireSkip), the newest tick within Within
//     (MisfireFireOnce), or up to Max missed ticks, oldest first, each
//     with its own tick row (MisfireFireAll).
//   - Client.Schedule with a Name is an upsert by (Workflow, Name): the
//     same name gives the same ScheduleID and row on every node and boot,
//     so an app can declare its schedules at start-up; an unchanged
//     declaration keeps its next fire time. A schedule without a Name is
//     new on every call.
//   - Queues: every run's queue (workflow.EffectiveQueue) is stored in
//     <prefix>run_exts with its Job.Retry override and idempotency key. A
//     client built WithQueues claims only its queues, at most each
//     queue's Workers at once, higher Priority tiers first; without it, it
//     claims every queue. Runs of a queue no started client serves wait.
//     QueueConfig.Limit caps a queue's in-flight step attempts across every
//     client sharing the database (CapQueueLimitGlobal): the claim takes a
//     per-queue lock row, then counts the queue's running steps with a live
//     lease, so two nodes cannot both take the last slot and a dead node's
//     slots free when its leases expire. Workers stays per client.
//   - Pauses (Pauser, SchedulePauser) are rows in <prefix>pauses and
//     <prefix>schedule_exts. The claim statement itself excludes held runs,
//     so a pause is obeyed by every client from its commit on and survives
//     restarts. A paused schedule's due ticks are reported TickSkipped
//     (reason paused) once across the cluster and never fire, not even
//     on resume: its next fire time moves past them.
//   - A failed attempt is judged by workflow.RetryPolicy.Next with the
//     run's Job.Retry (else the step's or workflow's policy) and the step's
//     stored counts: steps.failures is Attempts.N, <prefix>step_exts holds
//     Errors and First, so Until and MaxErrors hold across restarts and
//     nodes. A retry waits as a ready step whose due time is the end of
//     its backoff; while one does (and no attempt of the run executes) the
//     run reads StatusRetrying on every client, and RunInfo.NextAttempt,
//     NextAttemptAt and Error give that step's next attempt and its last
//     attempt's error (kept in <prefix>step_errs). A step returning
//     workflow.Discard ends its run with the stored status discarded
//     (StatusDiscarded) and an Err matching ErrDiscarded and ErrCancelled;
//     OnFailure does not run and Retry refuses it. A run out of retries,
//     MaxErrors or Until ends failed, unless the policy sets
//     RetryPolicy.DiscardOnExhaust (CapDiscardExhausted), which ends it
//     discarded, with no OnFailure. Retention keeps a
//     discarded run as long as a cancelled one (Retention.Cancelled).
//   - Chains: Job.Chain, and the edits a step makes with PrependToChain
//     and AppendToChain, are a row of <prefix>run_chains. An attempt's
//     edits are written in the transaction that records its success, so a
//     failed attempt's edits are dropped and a crash loses none. The run's
//     success inserts the next job as a new run carrying the rest of the
//     chain, in the same transaction; when that job's workflow is not
//     registered on the finishing client, the row waits until a client
//     that registers it hands it on. A failed, discarded or cancelled run
//     stops its chain; Retry of a failed run resumes it on success. Enqueue
//     middleware does not run for the jobs a chain hands on.
//   - Worker scaling (workflow.WorkerScaler): QueueLoads reads the depth
//     and oldest wait of the ready steps of each queue given to
//     WithQueues, and SetWorkers changes that queue's cap on this client
//     while it runs (not stored; a restart starts from WithQueues). Drive
//     it with workflow.BalanceLoop; nothing balances unless the app runs
//     one.
//   - Runs lists runs of every workflow in the database; Retry puts a
//     failed run back to pending with its succeeded steps kept, and
//     admission resumes it from the steps not yet done; Delete and
//     retention remove a run with its steps and side rows.
//   - Schedule windows and ScheduleWhen are decided on the firing node
//     before the firing transaction; a skipped tick still gets its tick
//     row, so one node reports it. OnTick observers hear every fired,
//     skipped and misfired tick after its commit (best effort on a crash).
//     Every run a schedule fires carries workflow.LabelSchedule.
//   - EnqueueMany writes several runs in one transaction (all or none);
//     BatchStore implements batch.Pruner.
//   - Drain stops claiming, waits for every attempt from claim to written
//     outcome, then stops; WithStopWhenIdle drains once no unfinished run
//     of the client's workflows (on its queues) existed for the grace.
//     DrainWithReport (workflow.ReportingDrainer, CapDrainReport) also
//     returns the attempts still running at the deadline, each with the
//     disposition workflow.DrainRequeued: it was handed back as ready
//     without spending an attempt.
//   - WithRecycle (workflow.Recycle: MaxJobs, MaxTime, MaxMemory) drains
//     the client the same way once a limit is reached, so a supervisor
//     restarts the process; StopCause returns the *workflow.RecycleError
//     and workflow.Serve returns it. Runs it never claimed stay queued.
//   - A label filter (RunQuery.Labels and, with CapLabelPrefix,
//     RunQuery.LabelPrefixes, in Runs and CancelAll) reads the run_labels
//     index: one row per label of a run, key and value cut to 191
//     characters, written with the run and removed with it. A prefix is a
//     LIKE pattern with its wildcards escaped. The exact labels are then
//     checked in Go, so a long value never matches wrongly.
//   - Run ends are delivered to OnRunFinished observers from the table,
//     claimed under a lease and marked after delivery: at least once,
//     including ends that happened while no client was running.
//
// # Time
//
// Due times (delays, sleeps, deadlines, backoff, timeouts, rate windows,
// cron) come from WithClock. Leases and the poll interval are wall time
// (WithLeaseClock), because they measure whether a worker is alive: a
// fake scheduling clock moved by an hour must not make every running step
// look abandoned. Times are stored as BIGINT Unix nanoseconds.
//
// Nodes whose clocks disagree compare due times and lease ends against
// different "now"s. WithDatabaseClock makes the database server's clock
// the one source for both (DatabaseClock: read at Start and every resync,
// advanced in between on the local monotonic clock, so a wall-clock jump on
// a node moves nothing). A lease holder fences itself: when a renewal has
// not landed a whole lease after the last one began, measured on its own
// lease clock, the attempt is cancelled with ErrLeaseLost and its outcome
// is not written, because another node may already hold the step.
// WithLeaseSkew makes the other nodes wait that much longer past a lease's
// end before taking it over (steps, OnFailure, run-end delivery, the prune
// lock), so clocks that disagree by less than the margin never let two
// nodes hold one lease.
//
// # Clusters
//
// Clients over one database and table prefix are workers of one queue. A
// client only claims, admits, fires and delivers for the workflows it has
// registered, so services with different workflows can share the tables.
// Cancel reaches a step running on another client at that client's next
// lease renewal.
//
// A client finds work another client made due at its next poll
// (WithPollInterval, a second by default). WithNotifier adds wake-ups on top:
// with pgnotify.New(db) on Postgres (sqlstore/pgnotify, its own module so
// only an app that uses it downloads pgx), an enqueue, a finished step, a retry or
// a resume on one client sends a NOTIFY and every idle client listening on
// the tables' channel starts at once. Measured on the host Postgres with a
// one-second poll, 15 samples each, enqueue to step start on another client:
// polling p50 591ms, p95 897ms; with pgnotify p50 38ms, p95 99ms (shared
// development machine under load). Polling stays as the fallback, so a lost
// notification only delays work.
//
// Every client fires cron ticks, and the unique tick row lets one fire per
// tick win: no election, and it survives a split brain. Where the fire must
// happen on one known node, WithLeaderElection (a LeaderElector over the
// tables' leaders row: a renewed lease, self-fencing, a Term that grows on
// each handover) or WithElector (any Elector: a Redis lock, a Kubernetes
// Lease) limits cron firing and housekeeping to the leader; the tick row
// stays as the second guard. Steps run on every client either way.
//
// WithFetchBatch sets how many rows one dispatcher query reads (default
// 100). Workers claim one step per query, each into a free worker, because
// a claimed step is leased and a lease held for a busy worker would keep
// the step from every other node.
//
// # Schedule overlap, trigger and history
//
// Each schedule has a schedule_lasts row with its overlap policy
// (Schedule.Overlap, Workflow.CronOverlap) and its last fire: the time and
// the run of the last tick or TriggerSchedule. Under OverlapSkip a tick is
// skipped (TickSkipped, TickReasonOverlap) while that run is unfinished, and
// TriggerSchedule refuses with an error matching workflow.ErrOverlap. The
// fire moves the last run with a compare-and-set on the run its decision
// read, so two fires deciding at once on two nodes start one run. A last
// run that was deleted or pruned does not block. Schedules reports Overlap
// and Last, with the last run's status read at list time.
//
// # Enqueue-only clients
//
// WithEnqueueOnly builds a client that only writes work (web nodes), while
// worker clients over the same tables run it; see WithEnqueueOnly for what
// a job of a workflow it did not register still gets.
//
// # Run facts and schedules
//
// Migration 008 adds run_infos, one row per run: Job.Tenant (StepInfo,
// RunInfo, RunQuery.Tenant), the result stored when the run succeeds
// (workflow.RunOutput of its final steps; Result, RunInfo.Output), the
// latest workflow.ReportProgress (RunInfo.Progress) and the nodes that
// claimed its attempts (RunInfo.AttemptedBy; the node of each recorded
// attempt error is in attempt_err_nodes). Reschedule moves a scheduled run;
// RunQuery.DueFrom and DueTo select delayed runs by RunInfo.RunAt. A
// workflow.Snooze puts its step back as the same attempt (status snoozed,
// run Waiting); a step's HeartbeatTimeout fails an attempt that stops
// calling workflow.Heartbeat (a beat also renews the lease, at most every
// third of it); Workflow.RunTimeout fails the run from its admission, and
// OnTimeout replaces OnFailure for every timeout (the kind is stored, so
// the run's error matches its sentinel after a restart). CancelStep stops a
// running attempt with workflow.ErrStepCancelled, on another client at its
// next lease renewal. Concurrency.FIFO keeps runs of one key in enqueue
// order past a rate limit too. Schedule.Seconds, Active and KeepRuns (and
// the Workflow.Cron equivalents) are stored in schedule_specs; KeepRuns is
// applied at each fire and at housekeeping; every fired run carries
// workflow.LabelTickAt.
//
// Every client reports itself in the nodes table every third of its lease
// (Nodes; WithNodeID) and leaves it on a clean stop; WithSchedulerOnly
// makes a client that fires schedules and runs no step, WithoutScheduler
// one that runs steps and fires nothing. Health answers liveness and
// readiness (started, database ping). OnLifecycle reports Inserted,
// Started, Retrying, Snoozed, Progress and Finished for the runs and
// attempts this client handles. QueueConfig.Weight draws among the queues
// of one priority by weight on the jitter source. WithPayloadLimit refuses
// big payloads. UniqueStore also records each key's holder run
// (middleware.UniqueHolders, migration 002_unique_holder of its list).
//
// # Operator actions and error history
//
// ForceComplete and ForceFail end a run from outside (workflow.RunForcer);
// Retry re-runs a force-failed one. Every failed attempt is kept in
// attempt_errors (RunInfo.Errors), the newest workflow.DefaultErrorHistory
// per run unless WithErrorHistory says otherwise. A step cut short by a
// clean stop (Start ctx cancelled, Stop) is handed back with its attempt
// refunded: the next worker runs it as the same attempt, and it is neither
// counted against the retry policy nor recorded as an error. A crash is not
// a clean stop: the step's lease expires and the takeover counts.
//
// # Captured output
//
// OutputStore (Client.OutputStore, or NewOutputStore with its own Migrate
// for an app without the queue) is a middleware.OutputSink that keeps each
// attempt's captured output in <prefix>outputs, bounded per run and per
// attempt (OutputLimits), and RunOutput reads a run's attempts back for an
// admin screen. A Client deletes a run's output with the run;
// OutputStore.PruneBefore bounds the table where no Client runs.
//
// # Batches
//
// Client.BatchStore is a durable batch.Store in the same database: one row
// per batch, Update atomic per batch on every engine.
//
// # Retention
//
// Finished runs are kept forever unless WithRetention says otherwise:
// deleting history is the app's decision. Retention sets a keep-for per
// terminal status (zero keeps forever) and a KeepLast count per workflow
// (only the newest N finished runs stay; either rule deletes), with
// per-workflow overrides. Prune deletes what the rules select in chunks
// of 100 (WithPruneChunk), each in a short transaction
// and each passed first to the WithArchive hook, whose error keeps the
// chunk; a run's steps and consumed-signal markers go with it. Prune never
// deletes a run that holds an idempotency key, whose end has not been
// delivered to an OnRunFinished observer (unless Retention.Undelivered,
// for clusters with no observer; without it such a cluster deletes
// nothing, which Prune reports in PruneResult.HeldUndelivered and the
// background prune logs as a warning), or that belongs to an open batch
// in Client.BatchStore. A batch kept in another store cannot be seen
// here, and its status poller reads each job's Status, so with retention
// on keep batches in Client.BatchStore or a job's run may be deleted
// before its batch finishes. A started client prunes every WithPruneInterval (default an
// hour) when it wins the prune lock's lease, so one client of a cluster
// prunes per interval; WithoutAutoPrune leaves Prune to the app's own
// scheduler. Old cron tick rows (older than WithTickRetention, default 24
// hours), unreachable signals and expired uniqueness locks are pruned by
// the dispatcher every WithHousekeepingEvery passes (default 50) whatever
// the retention.
//
// The queue's tables are hot: claims and admissions rewrite their rows, so
// on Postgres every finished run kept there adds index entries and every
// update a dead row for VACUUM. Retention keeps them small. To keep the
// history anyway, WithArchiveTable makes Prune move each run, with its
// steps' outputs, into the cold tables <prefix>runs_archives and
// <prefix>steps_archives in the transaction that deletes it, append-only and
// never read by the queue; Client.ArchivedRuns reads them back.
//
// # Transactional enqueue
//
// Client.EnqueueTx writes a run inside the app's own *sql.Tx, so it commits
// or rolls back with the app's writes (the transactional outbox, with no
// relay because the queue is this database). The run is written pending and
// admitted after the commit by the dispatcher, within WithPollInterval, or
// at once on a client that is woken with Client.Wake after the commit.
// Idempotency keys hold as for Enqueue; the insert runs under a savepoint, so
// a duplicate key never aborts the caller's transaction. Enqueue middleware
// does not run, because its effects would not roll back with the
// transaction. To enqueue transactionally on another backend (Hatchet,
// memory) or through middleware, write to the sqlstore/outbox package and
// let its relay enqueue after the commit, at least once.
//
// An app whose transactions are pgx transactions passes them through the
// sqlstore/pgxtx module: pgxtx.Run hands EnqueueTx (or outbox.Write) a
// *sql.Tx whose statements run on the app's pgx.Tx.
//
// Client.CompleteTx goes the other way: a running step writes its own
// success inside the app's *sql.Tx, so the app's side effect and the
// step's completion commit together or not at all. The write is fenced by
// the attempt's lease token (a step another client took over is refused
// with ErrLeaseLost) and needs no schema change; once the transaction
// commits, what the handler returns is ignored. The output is stored as
// given: step middleware that rewrites outputs (codecs, Encrypt, claim
// check) does not run on it.
//
// CompleteInTx (workflow.TxCompleter) is the same completion behind the
// core interface: it opens the transaction itself on the client's
// *sql.DB, hands it to the app's function (workflow.CompletionTx), and
// commits only when both the function and the completion succeed.
//
// Migration 014_checkpoints_coalesce_schedule_idempotency adds three side tables:
// <prefix>checkpoints (step checkpoints, CapCheckpoint: a save is fenced
// by the step's lease token in its own transaction, and a run's rows are
// deleted in the transaction that ends it; WithMaxCheckpoint caps their
// size), <prefix>run_nexts (the run pending behind a held key of a
// Workflow.Coalesce workflow, CapCoalesce: stored scheduled and never due
// until the holder's end promotes it in the same transaction, then
// admitted like any run under its concurrency keys, ConcurrencyLimits and
// rate limits; a fold under CoalesceKeepLast rewrites its payload,
// priority and stored concurrency and rate keys; EnqueueTx coalesces,
// EnqueueMany refuses a keyed job of such a workflow) and
// <prefix>schedule_keys (Schedule.IdempotencyKey and OnHeld,
// CapScheduleKey: a fire or trigger whose key is held records the tick
// with the holder as its run).
//
// # Uniqueness locks
//
// UniqueStore is a durable middleware.UniqueStore (ADR-0005): locks are
// rows of <prefix>unique_locks, so middleware.Unique holds across every
// process sharing the database, with MemoryUnique's semantics exactly. Take
// it from a Client (Client.UniqueStore, created by Client.Migrate) or build
// it with NewUniqueStore over any *sql.DB, which needs no running Client:
// an app on Hatchet with a database gets durable uniqueness that way. Its
// table has its own owner (ubgo/workflow/sqlstore/unique) in the same
// ledger, so UniqueStore.Migrate creates only that table. Expired
// locks are deleted by the dispatcher's prune, or by PruneExpired.
//
// # Debounce state
//
// DebounceStore is a durable middleware.DebounceStore: each debounce key's
// pending burst is a row of <prefix>debounces, so middleware.Debounce with
// WithDebounceStore debounces a key enqueued from every process sharing
// the database. Swap is atomic across processes (it locks the key's row
// before reading the burst it replaces; a first-insert race is retried), so
// every replaced run is cancelled once. Take it from a Client
// (Client.DebounceStore, created by Client.Migrate) or build it with
// NewDebounceStore over any *sql.DB; its table has its own owner
// (ubgo/workflow/sqlstore/debounce) in the shared <prefix>sqlb_migrations
// ledger. Bursts whose run has started are
// deleted by the dispatcher's housekeeping, or by PruneExpired.
//
// # Journal, bucket and data state
//
// JournalStore is a durable workflow.JournalStore (the memo of workflow.Memo
// and the helpers built on it): a run's memoised results are rows of
// <prefix>journals, so a step retried after a crash, on any node, gets them
// back. BucketStore is a durable workflow.BucketStore, the leaky bucket
// behind workflow.UpstreamLimit: one row per bucket key in <prefix>buckets,
// and Take is atomic across processes (it locks the key's row before
// reading the level; a first-insert race is retried), so every worker
// calling one upstream draws from one bucket; time is the now the caller
// passes. Take each from a Client (Client.JournalStore, Client.BucketStore,
// created by Client.Migrate) or build it with NewJournalStore or
// NewBucketStore over any *sql.DB; each has its own owner
// (ubgo/workflow/sqlstore/journal and ubgo/workflow/sqlstore/bucket) in the
// shared ledger. DataStore is a durable workflow.DataStore
// (folder, workflow and global data shared across runs): one row per
// scope and name in <prefix>data with a version, a conditional Put being
// one guarded UPDATE or one INSERT decided by the primary key;
// Client.DataStore or NewDataStore, owner ubgo/workflow/sqlstore/data.
// Inbox is a durable workflow.Inbox (idempotent consumption: the message
// IDs each consumer claimed or processed, one row per consumer and ID in
// <prefix>inboxes); MarkTx records a message inside the app's own
// transaction, so the record and the app's writes commit together and the
// message is processed exactly once; expired rows are deleted by the
// dispatcher's housekeeping or PruneExpired; Client.Inbox or NewInbox,
// owner ubgo/workflow/sqlstore/inbox.
//
// # Endpoint switches
//
// DisableStore is a durable middleware.DisableStore, the switches of
// middleware.AutoDisable: one row per key in <prefix>disabled_endpoints
// with its count of consecutive failures and whether it is disabled, so
// the failures of every worker sharing the database count together and an
// endpoint switched off by one is off for all of them until Enable. Fail
// is atomic across processes (one upsert computes the new count, the
// switch and whether this call flipped it from the old row, read back in
// the same transaction), so of any number of concurrent Fails exactly
// one reports the crossing and onDisable runs once. Take it from a Client
// (Client.DisableStore) or build it with NewDisableStore over any *sql.DB;
// its table has its own owner (ubgo/workflow/sqlstore/disable) in the
// shared ledger,
// applied by DisableStore.Migrate and not by Client.Migrate, so an app
// that never switches endpoints gets no table for it.
//
// # Dataset lineage
//
// LineageStore is a durable events.LineageStore, where events.Datasets
// keeps every produced dataset version and every version a trigger
// consumed: an append-only table <prefix>lineages, so every process
// sharing the database decides triggers from the same records and the
// lineage queries answer for the fleet. Record is an insert under a unique
// hash of the record's identifying fields, so the same fact recorded
// twice, by any process, keeps the first; Find orders by At (seconds and
// nanoseconds) and then by recording, newest first, with indexes for a
// dataset's records by kind, a run's records, and a trigger's records of a
// dataset. Take it from a Client (Client.LineageStore) or build it with
// NewLineageStore over any *sql.DB; its table has its own owner
// (ubgo/workflow/sqlstore/lineage), applied by
// LineageStore.Migrate and not by Client.Migrate.
// Migration 009 adds schedule_tenants:
// Schedule.Tenant, the Job.Tenant of every run the schedule fires or is
// triggered to run, reported in ScheduleInfo.Tenant. Migration 010 adds
// run_versions (CapWorkflowVersion): a versioned run's Workflow.Version,
// read by admission, claims and failure takeover, and checked before a
// sleep, signal or run timeout advances a run, so a client takes only the
// run versions its definition runs. A run's steps are its step rows,
// written by the node that admitted it: a worker claims only the steps
// its definition has, and one whose definition is newer than the run
// first brings the rows to its own steps (version.go). Migration 011
// adds fair_keys and run_fairs (CapRoundRobin, CapKeyWeights; fair.go): under
// ConcurrencyRoundRobin each admitted run gets a turn from its key
// (workflow.FairTurn), written in the admission transaction under the
// workflow's lock row; a claim that picks a step of a round-robin
// workflow hands that place to the claimable step of the same workflow
// and priority with the earliest turn and the two swap run_seq, so the
// workflow keeps its place among other workflows; and the admission read
// skips runs whose bucket is full, so one key's backlog never fills the
// fetch window (WithFetchBatch). Migration 012 adds run_limits
// (CapConcurrencyLimits; climits.go): for each admitted run of a workflow
// with Workflow.ConcurrencyLimits, its key value under each limit,
// written by the admission transaction under the workflow's lock row. A
// bucket's count is the rows whose run is active or failing, so a run
// that ends gives back every key at once; a waiting run is admitted only
// when all of its buckets have room, and no later run of the pass takes a
// key an earlier waiting run needs. Migration 013 adds run_holds
// (CapHoldWhileRunning; hold.go): each admitted run of a workflow with a
// key set to HoldWhileRunning gets a row, and the run parks (parked 1)
// once it has no step running and none claimable now, in the transaction
// after the one that recorded its attempt, or on the dispatcher's next
// pass. A parked run does not count in its HoldWhileRunning buckets and no
// worker claims its steps; when one of its steps is claimable again the
// admission pass unparks it at its original place (priority, then seq)
// once those buckets have room. A claim of such a workflow's step writes
// the run's row in its claim transaction and gives up when the run is
// parked, and parking writes the row before it checks the run, so a park
// and a claim of one run are serialised by the row's lock on every
// engine. Migration 015 adds run_scopes (CapConcurrencyScope; scope.go):
// for each run of a workflow with a limit that names a Scope, its key
// value under each scope, written when a client that has the workflow
// inserts the run, rewritten by each admission pass while the run waits,
// and replaced when it is admitted. A scoped bucket's count is the rows
// of the scope and key value whose run, of any workflow, is active or
// failing. The admission pass takes the workflow's lock row and then one
// lock row per scope (admit-scope:<scope>), in name order, and treats the
// runs of other workflows that wait on a scoped bucket (pending, or parked
// and ready again) as ahead of its own runs by priority, then seq, so a
// worker that has only one of the workflows still keeps the no-overtake
// rule across them. Register refuses a workflow whose MaxRuns or Hold for
// a scope differs from a workflow registered on the same client
// (workflow.CheckConcurrencyScopes); clients that each register only one
// of the workflows must be given the same values, since nothing in the
// database records them.
//
// # Database policies
//
// Three things about the database are pluggable, each with today's
// behaviour as the default:
//
//   - WithErrorClassifier: how a driver error is sorted into a lost unique
//     race, a retryable lock conflict or an outage (DefaultErrorClassifier
//     knows the drivers sqlb's contrib modules open). A transaction that
//     loses a lock race is tried WithTxAttempts times (default 5).
//   - Errors the classifier calls unavailable (a refused or dropped
//     connection, a server shutting down) are marked with
//     workflow.Unavailable, so errors.Is(err, workflow.ErrUnavailable)
//     holds and a failover client can tell an outage from a bad request.
//   - WithIDGenerator: how RunIDs, ScheduledIDs, step IDs and unnamed
//     ScheduleIDs are made (default "<kind>_<32 hex>"); an ID is 1 to 64
//     bytes, and a generator that errors fails the operation.
//
// # Placement
//
// WithTablePrefix starts every table name ("wf_" by default). On Postgres,
// WithSchema puts the tables in a schema of their own, and the migration
// ledger <prefix>sqlb_migrations beside them, its rows owned as
// "<owner>@<schema>.<prefix>", so the role that migrates needs CREATE on
// that schema only. SQLite and MySQL refuse WithSchema.
//
// # Which tables Migrate creates
//
// Client.Migrate (and Client.Contributions) applies a fixed set of owners:
// the queue's (MigrationOwner) and those of the stores that shipped inside
// it by v0.2.0, UniqueStore, DebounceStore, OutputStore, JournalStore
// (which PromiseStore shares), BucketStore, DataStore and Inbox. Every
// other store is an owner of its own on the same <prefix>sqlb_migrations
// ledger and is created only by that store's Migrate (or its Contribution
// in an app's own migrate.Auto call): the outbox (outbox.Outbox.Migrate),
// AggregateStore, DisableStore and LineageStore. The rule that decides it:
// upgrading the library never makes Client.Migrate create tables an app
// did not ask for, so a store added from now on always migrates on its
// own, and an app that uses one calls its Migrate next to Client.Migrate:
//
//	if err := c.Migrate(ctx); err != nil { ... }
//	agg := c.AggregateStore()
//	if err := agg.Migrate(ctx); err != nil { ... } // Client.Migrate does not create these tables
//
// A store's Migrate takes the same ledger lock as Client.Migrate, so both
// may run from every process at start-up. TestClientMigrateOwnersAreFixed
// in the engine tests pins the set.
//
// # Schema
//
// Every table is declared once (tables.go) and handed to sqlb's
// contrib/migrate auto mode as a contribution of its owner (contribute.go).
// Migrate runs migrate.Auto over them: it creates what the database lacks,
// records each change and each owner's state in the ledger
// <prefix>sqlb_migrations under the engine's migration lock, so concurrent
// Migrate calls are safe, and never drops anything. A change to a table is
// a change to its declaration with the owner's Generation raised
// (TestGenerations fails otherwise). Auto mode makes every kind of change
// on all three engines (on SQLite by a table rebuild), but every addition
// so far has been a table of its own, which no engine has to rewrite. An application that migrates its own modules
// with contrib/migrate passes Contributions in its one migrate.Auto call,
// with MigrateConfig (and LegacyLedgers in its Config.Legacy).
//
// Releases up to v0.2.7 built the same tables with numbered migrations
// (001_initial to 015_run_scopes, and each store's 001), recorded in
// <prefix>migrations. They are kept frozen in legacy.go as history only:
// the first Migrate of an auto-mode release copies each recorded row into
// the new ledger as a baseline row once its checksum matches the script,
// finds the tables equal to the declarations, and records the data work
// those migrations did as done (the run_ext, run_info and schedule_last
// backfills of 003, 008 and 006 and the discarded status of 004 run only on
// a database older than the migration; 005's label backfill,
// Client.IndexLabels, runs as a step over the runs past its watermark).
// The old ledger is only read. Tables and indexes follow the naming
// convention (wf_run_exts, wfrun_status_workflow); a database an earlier
// release made is renamed in place on the next Migrate, and a release
// before that one refuses the renamed database. Migrate and Start refuse a database a newer release
// migrated, with an error matching ErrSchemaTooNew (WithNewerSchema lives
// with an additive one). There are no down migrations.
//
// InstallScript returns the DDL of an empty database, per dialect and
// table options, for teams that ship DDL through goose, Atlas, Flyway,
// Liquibase or a DBA review. Start checks the tables, not the ledger, so a
// schema applied that way starts without Migrate; on a database that
// already holds runs, call Client.IndexLabels once, since the label
// backfill decodes JSON in Go.
package sqlstore
