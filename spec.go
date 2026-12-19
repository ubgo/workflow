package workflow

import (
	"context"
	"time"
)

// RunID identifies one run. Drivers treat it as opaque: the memory driver
// uses a counter, an engine uses its own ID format.
type RunID string

// String returns the ID as a string.
func (id RunID) String() string { return string(id) }

// IsZero reports whether the ID is unset.
func (id RunID) IsZero() bool { return id == "" }

// ScheduledID identifies a delayed start that has not begun yet. Engines
// such as Hatchet return it for a RunAt enqueue and hand out the RunID only
// once the run fires, so the two cannot share one field.
type ScheduledID string

// String returns the ID as a string.
func (id ScheduledID) String() string { return string(id) }

// IsZero reports whether the ID is unset.
func (id ScheduledID) IsZero() bool { return id == "" }

// ScheduleID identifies a recurring trigger made by Client.Schedule. The
// app stores it and passes it back to Unschedule.
type ScheduleID string

// String returns the ID as a string.
func (id ScheduleID) String() string { return string(id) }

// IsZero reports whether the ID is unset.
func (id ScheduleID) IsZero() bool { return id == "" }

// RunRef points at a run. ScheduledID is set while a delayed run has not
// started; RunID is set once it has. A driver that learns the RunID of a
// delayed run resolves it itself, so callers keep passing the RunRef they
// were given.
//
//ds:def id=runref-yjg7d4x5 owner=@khanakia stability=stable
type RunRef struct {
	RunID       RunID
	ScheduledID ScheduledID
}

// IsZero reports whether the ref points at nothing.
func (r RunRef) IsZero() bool { return r.RunID.IsZero() && r.ScheduledID.IsZero() }

// Workflow is a named graph of steps plus the policies that apply to every
// run of it. A one-step workflow is a plain background job.
//
//ds:def id=workflow-48xg8mdj owner=@khanakia stability=stable
type Workflow struct {
	// Name is the key Job.Workflow and Schedule.Workflow refer to.
	Name string

	// Steps form a DAG through Step.After. A step with no After starts
	// first; a plain list with no After runs its steps in parallel, so
	// chain them with After for sequence.
	Steps []Step

	// Cron lists 5-field expressions declared with the workflow and
	// evaluated in CronLocation. They are replaced, never duplicated, when
	// the workflow registers again. Needs CapCron.
	Cron []string

	// CronLocation is the time zone Cron is evaluated in. Nil means UTC
	// (the behaviour before the field existed); time.Local is refused, so
	// no declared cron runs in the host's implicit zone. Any zone but UTC
	// needs CapCronZone: a UTC-only engine refuses it rather than shifting
	// the expression, which would break across DST.
	CronLocation *time.Location

	// Misfire says what happens to Cron ticks the driver reached late or
	// not at all (nothing was running). The zero value is the driver's
	// default, documented in its package. Setting it without Cron is
	// invalid. See Misfire for the capability each policy needs.
	Misfire Misfire

	// Concurrency caps simultaneous runs per key. Nil means no cap.
	// Needs CapConcurrencyKey.
	Concurrency *Concurrency

	// ConcurrencyLimits cap simultaneous runs on further keys, each with
	// its own MaxRuns (one per connection and one per account, say). A run
	// is admitted only when Concurrency's bucket (when set) and its bucket
	// of every limit have room, and it takes all of them in one step, so
	// no run holds one key while it waits for another. With a limit set,
	// Concurrency may only use ConcurrencyQueueNewest. Needs
	// CapConcurrencyLimits; a driver without it refuses the workflow.
	ConcurrencyLimits []ConcurrencyLimit

	// RateLimits cap how often runs may start. Needs CapRateLimit.
	RateLimits []RateLimit

	// Idempotency says how Job.IdempotencyKey is treated. Empty means
	// IdempotencyOptional.
	Idempotency IdempotencyPolicy

	// Coalesce changes what an enqueue does whose idempotency key is held
	// by a run that has already left the queue (admitted by the driver,
	// so running or about to): instead of returning that run, it starts
	// one more run that waits until the holder ends, so work that arrives
	// while the holder runs is not lost. At most one such run waits per
	// key; further enqueues fold into it (Coalesce.Payload picks which
	// payload it keeps). A holder still in the queue absorbs enqueues as
	// usual. Nil keeps the plain behaviour. Needs CapCoalesce and
	// CapIdempotencyKey; see Coalesce.
	Coalesce *Coalesce

	// Retry is the default for steps whose Retry is nil. Its zero value
	// means no retries.
	Retry RetryPolicy

	// Timeout is the default per-step timeout. Zero means none.
	Timeout time.Duration

	// OnFailure runs once when a run fails for good, with the failing
	// step's input. Nil means nothing runs.
	OnFailure Handler

	// Queue is the default queue of this workflow's runs; Job.Queue
	// overrides it per run. Empty means DefaultQueue. A queue other than
	// DefaultQueue needs CapQueue. See QueueConfig for how workers serve
	// queues.
	Queue string

	// ScheduleWhen is asked before each tick of this workflow's schedules
	// fires: the declared Cron and every Client.Schedule of the workflow
	// alike (switch on tick.Name for a rule per schedule). Returning false
	// skips the tick, which tick observers see as TickSkipped with Reason
	// TickReasonWhen. Nil fires every tick. It lives on the workflow, not
	// on Schedule, because a condition is code that every node registers,
	// while a durable driver stores a Schedule as data and may fire it on
	// any node. It is called on the firing node with the driver's context
	// and must return quickly. Needs CapScheduleWhen.
	ScheduleWhen func(ctx context.Context, tick Tick) bool

	// CronWindows limits the declared Cron ticks to time-of-day windows on
	// CronLocation's wall clock. Zero means no limit. Needs
	// CapScheduleWindow.
	CronWindows Windows

	// CronOverlap is the overlap policy of every Cron entry: OverlapSkip
	// skips a tick while that entry's previous run is unfinished. The
	// zero value is OverlapAllow. Each entry is its own schedule, so one
	// entry's run does not hold back another's tick. It needs Cron.
	CronOverlap OverlapPolicy

	// CronSeconds says every Cron entry has six fields, seconds first
	// (cron.ParseSeconds). It is never guessed from the field count,
	// because six fields could as well mean a trailing year. Needs Cron
	// and CapCronSeconds.
	CronSeconds bool

	// CronActive limits the declared Cron to a period: ticks before
	// Active.From or from Active.Until on do not fire (see Active). Zero
	// means always. Needs Cron and CapScheduleActive.
	CronActive Active

	// CronKeepRuns keeps only the newest N finished runs fired by each
	// Cron entry; older finished runs are forgotten as RunDeleter would.
	// Zero keeps them all (the driver's retention still applies). Needs
	// Cron and CapScheduleKeep.
	CronKeepRuns int

	// RunTimeout caps a run's whole life, from its admission to its end
	// (waits and sleeps included). A run past it is ended: running
	// attempts see their ctx cancelled with cause ErrRunTimeout, and the
	// run fails with an error matching ErrRunTimeout and ErrTimeout, which
	// is never retried. Zero means none. Needs CapRunTimeout.
	RunTimeout time.Duration

	// OnTimeout runs once, in place of OnFailure, when a run fails for
	// good because of a timeout (IsTimeout: a step attempt past its
	// Timeout on its last attempt, a wait past its deadline, a heartbeat
	// timeout or RunTimeout), with the failing step's input (the run's
	// payload for RunTimeout outside any step). Nil means OnFailure runs
	// for timeouts too. Needs CapRunTimeout.
	OnTimeout Handler

	// Version is the version of this definition of the workflow (LO-11,
	// rolling deploys): every run records the Version of the client that
	// enqueued it, and a worker admits, runs and advances only runs whose
	// version lies in [MinVersion, Version], so while old and new workers
	// run side by side a run started by new code never reaches a worker
	// running old code; it waits until a worker that knows its version
	// takes it. Bump it when a change would break runs in flight on the
	// old code (steps added, removed, renamed or reordered, a payload
	// shape changed). Zero is unversioned: such a worker runs only runs
	// of version zero. StepInfo.Version and RunInfo.Version report a
	// run's version, so a handler can keep an old path for old runs.
	// Needs CapWorkflowVersion when Version or MinVersion is set.
	Version int

	// MinVersion is the oldest run version this definition still runs;
	// runs of a lower version wait for a worker that runs them. Zero
	// means every version up to Version, unversioned runs included, so a
	// new definition drains the runs its predecessors started. Set it to
	// Version to pin each run to the code that started it.
	MinVersion int
}

// RunsVersion reports whether a worker with this definition runs a run
// of version v: MinVersion <= v <= Version.
//
//ds:def id=workflow-runsversion-r83ptyyz owner=@khanakia stability=stable
func (w Workflow) RunsVersion(v int) bool { return v >= w.MinVersion && v <= w.Version }

// StepKind is what a step does. Exactly one kind is set per step.
//
//ds:def id=stepkind-5k3zmmg5 owner=@khanakia stability=stable
type StepKind string

// The step kinds.
const (
	//ds:def id=steprun-edqhadj2 owner=@khanakia stability=stable
	StepRun StepKind = "run" // calls Step.Run
	//ds:def id=stepwait-q3hc85tv owner=@khanakia stability=stable
	StepWait StepKind = "wait" // suspends until an Event matches Step.Wait
	//ds:def id=stepsleep-ny78cwqa owner=@khanakia stability=stable
	StepSleep StepKind = "sleep" // suspends for Step.Sleep
)

// Step is one node of a workflow. Exactly one of Run, Wait and Sleep is
// set; Validate rejects anything else.
//
//ds:def id=step-hwhpkdfd owner=@khanakia stability=stable
type Step struct {
	// Name is unique within the workflow; After refers to it.
	Name string

	// After names the parent steps that must succeed before this one
	// starts. Empty means the step starts with the run.
	After []string

	// Run is the code the step executes.
	Run Handler

	// Wait suspends the run until a matching Event or the deadline.
	// Needs CapWaitForEvent.
	Wait *WaitSpec

	// Sleep suspends the run for this long. Needs CapDurableSleep.
	Sleep time.Duration

	// Retry overrides the workflow default. Nil means the workflow's;
	// RetriesNone() means never retry. See EffectiveRetries.
	Retry *RetryPolicy

	// Timeout caps one attempt. Zero means the workflow default.
	Timeout time.Duration

	// HeartbeatTimeout fails an attempt that goes this long without
	// calling Heartbeat (counted from the attempt's start, then from each
	// Heartbeat), with an error matching ErrHeartbeatTimeout and
	// ErrTimeout; the step's retry policy then applies. It catches a
	// handler that hangs well before a long Timeout would. Zero means
	// none. Run steps only. Needs CapHeartbeat.
	HeartbeatTimeout time.Duration

	// Slots is how many of the client's worker slots one attempt of the
	// step holds while it runs (FC-11): a step that needs four times the
	// memory or CPU of an ordinary one sets 4, so a pool of eight runs it
	// beside at most four others. Zero and one mean one slot. Above one it
	// needs CapSlotCost, and a client refuses a workflow whose step needs
	// more slots than its whole pool. Run steps only.
	Slots int
}

// Kind reports which kind the step is, or "" when none or several are
// set (an invalid step).
//
//ds:def id=step-kind-xew6agd5 owner=@khanakia stability=stable
func (s Step) Kind() StepKind {
	var kinds []StepKind
	if s.Run != nil {
		kinds = append(kinds, StepRun)
	}
	if s.Wait != nil {
		kinds = append(kinds, StepWait)
	}
	if s.Sleep != 0 {
		kinds = append(kinds, StepSleep)
	}
	if len(kinds) != 1 {
		return ""
	}
	return kinds[0]
}

// WaitSpec is a durable wait: the run releases its worker until Signal
// delivers an Event with the same name and key, or the wait expires. At
// most one of Deadline and Timeout is set; neither means wait forever.
//
//ds:def id=waitspec-9t4kcwbt owner=@khanakia stability=stable
type WaitSpec struct {
	// Event is the event name to wait for.
	Event string

	// Key is a fixed key, the same for every run of the workflow. Empty
	// matches an Event with an empty key. Use KeyFrom for a key that
	// differs per run.
	Key string

	// KeyFrom derives the key per run, so many runs of one workflow can
	// wait on the same event name for different things ("payment.succeeded
	// for THIS order"). The driver evaluates it once, when the wait step
	// begins, against the run's Job (its original Payload and Labels, not
	// the step's input), and Signal matches Event.Key against the result.
	// Func is evaluated in Go by any driver (ResolveKey does it); Expr is
	// an expression in the engine's language over the run input (Hatchet's
	// CEL), and a driver without one refuses it with an UnsupportedError.
	// At most one of Key and KeyFrom is set.
	KeyFrom ConcurrencyKey

	// OwnRun makes the wait take the signals addressed to this run by its
	// ID (SignalRun, SignalParent): the key is RunKey of the run's own
	// RunID, which the driver resolves when the wait step begins, so a
	// child, an operator or another service can signal one run without
	// the app inventing a key. Key and KeyFrom stay empty. It needs
	// CapWaitOwnRun (WP-22).
	OwnRun bool

	// Deadline is the absolute time the wait fails.
	Deadline time.Time

	// Timeout is how long the wait lasts from when it begins.
	Timeout time.Duration
}

// ResolveKey returns the key a run waits on: KeyFrom.Func applied to job
// when set, else the fixed Key. A KeyFrom.Expr is the engine's to
// evaluate, so here it returns an UnsupportedError naming the field; a
// driver that evaluates expressions handles that case before calling.
//
//ds:def id=waitspec-resolvekey-ey3s9dka owner=@khanakia stability=stable
func (w WaitSpec) ResolveKey(job Job) (string, error) {
	switch {
	case w.OwnRun:
		return "", Unsupported("WaitSpec.OwnRun", "this driver does not resolve a wait key from the run ID")
	case w.KeyFrom.Func != nil:
		return w.KeyFrom.Func(job), nil
	case w.KeyFrom.Expr != "":
		return "", Unsupported("WaitSpec.KeyFrom.Expr", "this driver evaluates Go key functions only")
	}
	return w.Key, nil
}

// ResolveKeyFor is ResolveKey for the run run: an OwnRun wait resolves to
// RunKey(run), and every other wait to ResolveKey(job). Drivers with
// CapWaitOwnRun call it where they would call ResolveKey; a zero run
// with OwnRun is refused, since the wait would match no run's address.
func (w WaitSpec) ResolveKeyFor(job Job, run RunID) (string, error) {
	if !w.OwnRun {
		return w.ResolveKey(job)
	}
	if run.IsZero() {
		return "", invalidf("WaitSpec.OwnRun: the run has no ID")
	}
	return RunKey(run), nil
}

// Event resumes runs waiting on a matching WaitSpec. Its Payload becomes
// the wait step's output.
//
//ds:def id=event-vwnku48b owner=@khanakia stability=stable
type Event struct {
	Name    string
	Key     string
	Payload []byte
}

// Job is one request to run a workflow.
//
//ds:def id=job-j5g728nc owner=@khanakia stability=api
type Job struct {
	// Workflow is the registered workflow name.
	Workflow string

	// Payload is the input of the first steps.
	Payload []byte

	// RunAt delays the start. Zero means now. Needs CapDelayedStart.
	RunAt time.Time

	// IdempotencyKey dedups enqueues while a run holding the key has not
	// finished. Honoured per the workflow's Idempotency policy; needs
	// CapIdempotencyKey.
	IdempotencyKey string

	// Labels carry app metadata (source, trace) explicitly, so a
	// middleware can require one instead of trusting a context convention.
	Labels map[string]string

	// Tenant is the tenant the run belongs to, a first-class field rather
	// than a label convention: drivers store it, report it on
	// StepInfo.Tenant and RunInfo.Tenant, and filter by it
	// (RunQuery.Tenant). Empty means none. It must pass ValidateTenant.
	// Each chained job carries its own Tenant. Needs CapTenant.
	Tenant string

	// Priority orders runs waiting for a worker: higher goes first. Zero
	// is the default priority.
	Priority int

	// Queue overrides the workflow's queue for this run. Empty means the workflow's (EffectiveQueue). Needs
	// CapQueue, and CapQueueOverride when it differs from the workflow's
	// queue (CheckJobQueue).
	Queue string

	// Retry replaces every step's effective policy for this run (a retry
	// budget chosen per dispatch), so it wins over Step.Retry and Workflow.Retry;
	// see EffectiveRetriesFor. It is data only: NoRetryOn and DelayFor
	// must be nil (ValidateJob refuses them), because a durable driver
	// stores the job and cannot store a function. Nil means no override.
	// Needs CapJobRetry plus what the policy itself needs.
	Retry *RetryPolicy

	// Chain lists the jobs that run after this one, in order: when this
	// run succeeds the driver enqueues Chain[0] carrying Chain[1:] as its
	// own Chain (NextInChain), so each job starts only once the one before
	// it succeeded. A run that fails, is discarded or is cancelled ends
	// the chain. A running step may edit the rest of its run's chain with
	// PrependToChain and AppendToChain. The chain is data stored with the
	// run, so on a durable driver it survives a crash. Enqueue middleware
	// runs for this job only, not for the jobs the driver enqueues later.
	// At most MaxChainJobs jobs; each passes ValidateJob. Needs CapChain
	// plus what every chained job needs.
	Chain []Job
}

// Schedule is a recurring trigger made at run time (per tenant, per user),
// as opposed to Workflow.Cron, which is declared with the workflow.
type Schedule struct {
	// Name is a stable, human-readable name an engine may show. A
	// schedule with a Name is upserted by (Workflow, Name) on every
	// driver: calling Schedule again with the same name returns the same
	// ScheduleID and replaces that schedule instead of adding a second, so
	// an app can declare its schedules at every boot. Without a Name every
	// call adds a schedule.
	Name string

	// Workflow is the registered workflow to run.
	Workflow string

	// Cron is a 5-field cron expression.
	Cron string

	// Location is the time zone Cron is evaluated in. It is required, so
	// no schedule is ever evaluated in an implicit zone; use time.UTC for
	// UTC. time.Local is refused for the same reason: it differs from
	// machine to machine. A driver whose engine only runs UTC crons returns an
	// UnsupportedError for any other zone rather than shifting it.
	Location *time.Location

	// Input is the payload of each fired run.
	Input []byte

	// Labels are copied onto each fired run's Job.Labels. Keys under a
	// reserved prefix (ReservedLabelPrefixes) are refused.
	Labels map[string]string

	// Misfire says what happens to ticks the driver reached late or not
	// at all. The zero value is the driver's default.
	Misfire Misfire

	// Windows limits ticks to time-of-day windows on Location's wall
	// clock (only between, or never between, two times). A tick outside them is
	// skipped, which tick observers see as TickSkipped with Reason
	// TickReasonWindow. Zero means no limit. Needs CapScheduleWindow.
	Windows Windows

	// Overlap is the schedule's overlap policy: OverlapSkip skips a tick
	// (and refuses a manual trigger with ErrOverlap) while the run of
	// its previous fire is unfinished. The zero value is OverlapAllow.
	Overlap OverlapPolicy

	// Seconds says Cron has six fields, seconds first (cron.ParseSeconds).
	// Needs CapCronSeconds.
	Seconds bool

	// Active limits the schedule to a period (see Active). Zero means
	// always. Needs CapScheduleActive.
	Active Active

	// KeepRuns keeps only the newest N finished runs this schedule fired;
	// older finished runs are forgotten as RunDeleter would. Zero keeps
	// them all. Needs CapScheduleKeep.
	KeepRuns int

	// Tenant is the Job.Tenant of every run the schedule fires, by tick or
	// by TriggerSchedule, so a per-tenant schedule's runs are found by
	// RunQuery.Tenant like any other run of that tenant. Empty means none.
	// It must pass ValidateTenant and is stored with the schedule. Needs
	// CapTenant.
	Tenant string

	// IdempotencyKey is a key template applied to every run the schedule
	// fires, by tick and by TriggerSchedule, as that run's
	// Job.IdempotencyKey, with the same semantics: while a run of the
	// workflow holding the key is unfinished, the fire starts nothing (a
	// tick is reported fired with the holder as its run). A fixed text
	// keeps one run of the schedule's work at a time, shared with jobs
	// enqueued by hand under the same key; a placeholder gives one key per
	// fire or per period (see ExpandScheduleKey for the placeholders:
	// {fire} and the calendar periods {day}, {week}, {month}, {quarter},
	// {year} on Location's wall clock). The workflow's Idempotency policy
	// applies as for any key. Empty means none. Needs CapScheduleKey and
	// CapIdempotencyKey.
	IdempotencyKey string

	// OnHeld says what TriggerSchedule does when the key IdempotencyKey
	// expands to is held by an unfinished run: HeldReturnExisting (the
	// default, also the empty value) returns that run's RunRef as
	// Enqueue does, marking the EnqueueOutcome a duplicate; HeldRefuse
	// returns an error wrapping ErrDuplicate. Ticks always behave as
	// HeldReturnExisting: a tick has no caller to refuse. It needs
	// IdempotencyKey.
	OnHeld HeldPolicy
}

// MisfirePolicy is what a scheduler does with cron ticks it missed: ticks
// that fell due while nothing was running, or that it reached late.
//
//ds:def id=misfirepolicy-pupp8x7w owner=@khanakia stability=stable
type MisfirePolicy string

// The misfire policies. A driver declares the ones it honours through
// CapMisfireSkip, CapMisfireFireOnce and CapMisfireFireAll and refuses the
// rest; the empty policy is the driver's own default and needs nothing.
const (
	// MisfireSkip drops every missed tick: a tick fires only when the
	// scheduler reaches it within MisfireGrace of its time (a 09:00 digest
	// must not go out at 14:00).
	MisfireSkip MisfirePolicy = "skip"
	// MisfireFireOnce fires the most recent missed tick once and drops the
	// older ones.
	MisfireFireOnce MisfirePolicy = "fire_once"
	// MisfireFireAll fires every missed tick, oldest first, at most
	// Misfire.Max of them per catch-up (a daily report per missed day).
	MisfireFireAll MisfirePolicy = "fire_all"
)

// MisfireGrace is how late MisfireSkip still fires a tick: a scheduler
// wakes a little after a tick's time even when nothing was missed, and a
// tick reached within this window is on time, not missed.
//
//ds:def id=misfiregrace-ruw2h32f owner=@khanakia stability=stable
const MisfireGrace = time.Minute

// Misfire is a cron misfire policy. The zero value means the driver's
// default.
//
//ds:def id=misfire-hwbgv2py owner=@khanakia stability=stable
type Misfire struct {
	// Policy is what happens to missed ticks. Empty is the driver default.
	Policy MisfirePolicy

	// Within drops a missed tick reached more than this long after its
	// time, for MisfireFireOnce and MisfireFireAll (a starting deadline).
	// Zero means no limit. MisfireSkip uses MisfireGrace and refuses it.
	Within time.Duration

	// Max caps how many missed ticks MisfireFireAll fires per catch-up:
	// the newest Max, oldest first. Required (at least 1) for
	// MisfireFireAll and refused for the other policies, so a backfill is
	// never unbounded by accident.
	Max int
}

// IsZero reports whether m is the driver default.
func (m Misfire) IsZero() bool { return m == Misfire{} }

// IsUTC reports whether loc evaluates times as UTC: nil (which Workflow.
// CronLocation treats as UTC), time.UTC, or a zone named "UTC".
//
//ds:def id=isutc-aj4baxqq owner=@khanakia stability=stable
func IsUTC(loc *time.Location) bool {
	return loc == nil || loc == time.UTC || loc.String() == "UTC"
}

// ConcurrencyStrategy is what happens when a run arrives for a key that
// is already at Concurrency.MaxRuns.
type ConcurrencyStrategy string

// The concurrency strategies. They map onto Hatchet's limit strategies; a
// driver that cannot do one returns an UnsupportedError.
//
// Under DropNewest and CancelNewest, a run that arrives for a full bucket
// is still created: Enqueue returns its RunRef and a nil error, its Status
// is StatusCancelled, and none of its steps runs. An enqueue is therefore
// never an error because of concurrency, on any driver.
const (
	//ds:def id=concurrencyqueuenewest-ttfpmmum owner=@khanakia stability=stable
	ConcurrencyQueueNewest ConcurrencyStrategy = "queue_newest" // the new run waits
	//ds:def id=concurrencydropnewest-djnbu5nc owner=@khanakia stability=stable
	ConcurrencyDropNewest ConcurrencyStrategy = "drop_newest" // the new run is dropped; see below
	//ds:def id=concurrencycancelnewest-59va9tax owner=@khanakia stability=stable
	ConcurrencyCancelNewest ConcurrencyStrategy = "cancel_newest" // the new run is cancelled; see below
	//ds:def id=concurrencycancelinprogress-xwcnbcnw owner=@khanakia stability=stable
	ConcurrencyCancelInProgress ConcurrencyStrategy = "cancel_in_progress" // the running one is cancelled
	//ds:def id=concurrencyroundrobin-rd8zthfc owner=@khanakia stability=stable
	ConcurrencyRoundRobin ConcurrencyStrategy = "round_robin" // keys take turns (CapRoundRobin; weights: Concurrency.Weight)
)

// Concurrency caps simultaneous runs per key: each distinct key value is
// its own bucket of MaxRuns.
//
//ds:def id=concurrency-h4md62gd owner=@khanakia stability=stable
type Concurrency struct {
	// Key derives the bucket. A zero Key puts every run in one bucket.
	Key ConcurrencyKey

	// MaxRuns is the cap per bucket; it must be at least 1.
	MaxRuns int

	// Strategy applies when a bucket is full. Empty means
	// ConcurrencyQueueNewest.
	Strategy ConcurrencyStrategy

	// FIFO promises that the runs queued on one key start in the order
	// they were enqueued (higher Job.Priority still goes first). With
	// MaxRuns 1 that is a per-key sequence: one at a time, in insert
	// order. Only with ConcurrencyQueueNewest (the default). Needs
	// CapKeyFIFO.
	FIFO bool

	// Weight gives each key its share of the workers under
	// ConcurrencyRoundRobin (FC-06): while keys have work waiting, a key
	// of weight 3 gets three turns for every turn of a key of weight 1.
	// nil gives every key weight 1; a result below 1 counts as 1 and one
	// above MaxKeyWeight as MaxKeyWeight. The driver calls it in Go when
	// it admits a run of the key, so it may read a plan table or a
	// config, but should be fast. KeyWeights builds one from a map. Only
	// with ConcurrencyRoundRobin; needs CapKeyWeights.
	Weight func(key string) int

	// Hold says how long a run keeps its slot in this bucket. Empty means
	// HoldWholeRun: from admission until the run ends, retry backoffs,
	// snoozes, sleeps and waits included. HoldWhileRunning gives the slot
	// back while the run has nothing executing and nothing waiting for a
	// worker, and takes it again before its next step runs (see
	// ConcurrencyHold). HoldWhileRunning needs CapHoldWhileRunning and
	// only goes with ConcurrencyQueueNewest and without FIFO.
	Hold ConcurrencyHold
}

// ConcurrencyHold is how long a run keeps its concurrency slot
// (Concurrency.Hold, ConcurrencyLimit.Hold).
//
// Under HoldWhileRunning a run that has nothing executing and nothing
// waiting for a worker (every unfinished step is in a retry backoff,
// snoozed, in a durable sleep or waiting for an event or signal) gives
// back the slot of every key set to HoldWhileRunning, so the runs waiting
// on those keys can start. When its parked work becomes ready again (the
// backoff, snooze or sleep ends, the event arrives) it rejoins admission
// at its original place in admission order (higher Job.Priority first,
// then enqueue order), not at the back of the line, and takes the slots
// of all those keys in one step only when every one of them has room;
// until then its ready step does not run. The several-keys fairness rule
// (ConcurrencyLimit) applies to it there like to a new run. Rejoining is
// not a new start, so rate limits are not counted again. A run with any
// step executing or queued for a worker keeps its slots, so a run with
// one step running and another in backoff holds them. A run that ends
// while parked (cancelled, a wait timed out) ends without taking its
// slots back; its OnFailure handler runs outside the cap. Keys set to
// HoldWholeRun stay held while the run is parked.
//
//ds:def id=concurrencyhold-k3v8qw2m owner=@khanakia stability=stable
type ConcurrencyHold string

// The hold policies. The zero value is HoldWholeRun.
const (
	// HoldWholeRun keeps the slot from admission until the run ends.
	//ds:def id=holdwholerun-p7d2xn4c owner=@khanakia stability=stable
	HoldWholeRun ConcurrencyHold = "whole_run"
	// HoldWhileRunning keeps the slot only while the run has a step
	// executing or waiting for a worker (CapHoldWhileRunning).
	//ds:def id=holdwhilerunning-r9f5mt6b owner=@khanakia stability=stable
	HoldWhileRunning ConcurrencyHold = "while_running"
)

// Valid reports whether h is empty or one of the hold constants.
func (h ConcurrencyHold) Valid() bool {
	return h == "" || h == HoldWholeRun || h == HoldWhileRunning
}

// WhileRunning reports whether h is HoldWhileRunning.
func (h ConcurrencyHold) WhileRunning() bool { return h == HoldWhileRunning }

// HoldsWhileRunning reports whether any concurrency key of wf
// (Concurrency or a ConcurrencyLimits entry) is HoldWhileRunning: the
// workflow's runs give back slots while they are parked.
//
//ds:def id=holdswhilerunning-w2c8ka5t owner=@khanakia stability=stable
func HoldsWhileRunning(wf Workflow) bool {
	if wf.Concurrency != nil && wf.Concurrency.Hold.WhileRunning() {
		return true
	}
	for _, l := range wf.ConcurrencyLimits {
		if l.Hold.WhileRunning() {
			return true
		}
	}
	return false
}

// ConcurrencyLimit is one more concurrency key of a workflow
// (Workflow.ConcurrencyLimits): each distinct key value is its own bucket
// of MaxRuns, counted apart from Workflow.Concurrency and from the other
// limits, and scoped to the workflow like Concurrency's buckets, unless
// Scope names a set of buckets several workflows share.
//
// A run that finds any of its buckets full waits; it is never dropped or
// cancelled for it. Admission is all or nothing: a run takes a slot in
// every one of its buckets at once and gives them all back when it ends.
// The fairness every driver with CapConcurrencyLimits keeps: in admission
// order (higher Job.Priority first, then enqueue order), a waiting run is
// never overtaken on any of its keys by a run behind it, so a run that
// needs two keys is not starved by a stream of runs that need only one of
// them. The price is head-of-line waiting: a later run that shares a key
// with an earlier waiting run waits behind it even when that key has room.
//
//ds:def id=concurrencylimit-5anrp8rw owner=@khanakia stability=stable
type ConcurrencyLimit struct {
	// Key derives the bucket. A zero Key puts every run of the workflow
	// in one bucket of this limit.
	Key ConcurrencyKey

	// MaxRuns is the cap per bucket; it must be at least 1. With MaxRunsOf
	// it is the cap used when MaxRunsOf fails.
	MaxRuns int

	// MaxRunsOf, when set, gives the cap of the bucket whose key value is
	// key, asked at every admission pass, so a cap can change while the
	// client runs (a setting an operator edits in a database, a cap per
	// tenant). A result of 0 or less is no cap for that bucket (NoCap: a
	// run waiting on another key never reserves it); an error
	// falls back to MaxRuns. A lowered cap admits nothing new until the
	// bucket is under it (running runs are never stopped); a raised one
	// admits waiting runs at the next admission pass (the next enqueue, a
	// run ending, or the store's own poll). It is called while the store
	// admits runs, often under its lock: keep it fast and free of side
	// effects (read a cached value). Workflows sharing a Scope must all
	// set it or none (CheckConcurrencyScopes). Needs CapMaxRunsOf.
	MaxRunsOf func(ctx context.Context, key string) (int, error)

	// Hold says how long a run keeps its slot in this limit's bucket, as
	// Concurrency.Hold does. Empty means HoldWholeRun; HoldWhileRunning
	// needs CapHoldWhileRunning. Each limit has its own: a run parked in
	// a backoff gives back the keys set to HoldWhileRunning and keeps the
	// others.
	Hold ConcurrencyHold

	// Scope shares this limit's buckets with every workflow whose limit
	// names the same Scope: a run of any of them counts against the
	// bucket of its key value, so with MaxRuns 1 at most one run of all
	// those workflows holds one key value at a time (a sync and a check
	// workflow that call the same account, say). Each workflow keeps its
	// own Key, so they may read the value from different labels or
	// payloads. Empty keeps the buckets to this workflow. MaxRuns and
	// Hold belong to the scope: every workflow naming it must declare the
	// same ones, and one workflow names a scope once
	// (CheckConcurrencyScopes). The fairness rule of ConcurrencyLimit
	// holds across the workflows: in admission order, a waiting run is
	// never overtaken on a shared key by a run of any workflow behind
	// it. Needs CapConcurrencyScope.
	Scope string
}

// MaxKeyWeight is the largest Concurrency.Weight a driver honours; larger
// weights count as MaxKeyWeight.
//
//ds:def id=maxkeyweight-wvwmrvcb owner=@khanakia stability=stable
const MaxKeyWeight = 1 << 20

// KeyWeights returns a Concurrency.Weight that reads weights from a map,
// with def for a key the map does not list.
//
//ds:def id=keyweights-uwk8upj9 owner=@khanakia stability=stable
func KeyWeights(weights map[string]int, def int) func(key string) int {
	m := make(map[string]int, len(weights))
	for k, v := range weights {
		m[k] = v
	}
	return func(key string) int {
		if w, ok := m[key]; ok {
			return w
		}
		return def
	}
}

// FairStride is the virtual time one turn of a key of weight w costs
// under ConcurrencyRoundRobin: MaxKeyWeight / w, with w clamped to
// 1..MaxKeyWeight. See FairTurn.
//
//ds:def id=fairstride-zq442xay owner=@khanakia stability=stable
func FairStride(w int) int64 {
	w = min(max(w, 1), MaxKeyWeight)
	return MaxKeyWeight / int64(w)
}

// FairTurn is the start-time fair queueing step every driver applies when
// it admits a run of a ConcurrencyRoundRobin workflow, so every driver
// gives the same shares. pass is where the key's previous run ended in
// virtual time (zero for a new key) and now is the workflow's virtual
// time: the smallest start tag of the workflow's runs waiting for a
// worker, or, when none waits, the largest pass of any key. The run gets
// start tag max(pass, now), so a key that had nothing waiting rejoins at
// the current turn and gets no credit for the time it was idle, and the
// key's pass moves to start + FairStride(w). The driver serves the
// waiting runs of the workflow in start tag order (then arrival).
//
//ds:def id=fairturn-usczqc7a owner=@khanakia stability=stable
func FairTurn(pass, now int64, w int) (start, next int64) {
	start = max(pass, now)
	return start, start + FairStride(w)
}

// FairWeight returns c's weight for key: 1 when c or its Weight is nil.
// Drivers call it when they admit a run.
//
//ds:def id=fairweight-a77ybjht owner=@khanakia stability=stable
func FairWeight(c *Concurrency, key string) int {
	if c == nil || c.Weight == nil {
		return 1
	}
	return min(max(c.Weight(key), 1), MaxKeyWeight)
}

// ConcurrencyKey derives a key from a job: the concurrency bucket, the
// rate-limit bucket, or a per-run wait key (WaitSpec.KeyFrom). It has two
// forms: a Go function (in-process drivers) or an expression in the
// engine's own language (Hatchet's CEL). A driver that cannot evaluate the
// form it is given returns an UnsupportedError naming the field. Build it
// with KeyFunc or KeyExpr.
//
//ds:def id=concurrencykey-hp6bd4qc owner=@khanakia stability=stable
type ConcurrencyKey struct {
	Func func(Job) string
	Expr string
}

// KeyFunc returns a ConcurrencyKey computed by a Go function.
//
//ds:def id=keyfunc-tcu6ntgg owner=@khanakia stability=stable
func KeyFunc(f func(Job) string) ConcurrencyKey { return ConcurrencyKey{Func: f} }

// KeyExpr returns a ConcurrencyKey written in the engine's expression
// language.
//
//ds:def id=keyexpr-gvanv9aq owner=@khanakia stability=stable
func KeyExpr(expr string) ConcurrencyKey { return ConcurrencyKey{Expr: expr} }

// IsZero reports whether the key is unset (one bucket for the workflow).
func (k ConcurrencyKey) IsZero() bool { return k.Func == nil && k.Expr == "" }

// RateLimit caps run starts per key value: at most Limit starts per window
// of length Per. The contract admits both fixed-window and sliding-window
// engines; for one key, every driver guarantees all three of:
//
//   - (a) no span of length Per contains more than 2*Limit starts (a fixed
//     window allows a burst at the end of one window and the start of the
//     next, never more);
//   - (b) N starts take at least (ceil(N/Limit) - 2) * Per from the first
//     to the last (they fill at least ceil(N/Limit) windows, and a fixed
//     window engine may start runs at the very end of the first and the
//     very start of the last: Limit 2, six starts at 0:59.9, 1:00 and
//     2:00 span 60.1s, not 120s);
//   - (c) within one window, at most Limit runs start.
//
// A driver may be stricter (a sliding window keeps any span of length Per
// to Limit starts) and documents which kind it is. A run held back by the
// limit stays queued; it is delayed, never dropped.
//
//ds:def id=ratelimit-n8n9g5d8 owner=@khanakia stability=stable
type RateLimit struct {
	// Key derives the limited bucket. Zero means one bucket for the
	// workflow.
	Key ConcurrencyKey

	// Limit is the number of starts allowed per window; at least 1.
	Limit int

	// Per is the window length; positive.
	Per time.Duration
}

// IdempotencyPolicy says how Job.IdempotencyKey is treated.
type IdempotencyPolicy string

// The idempotency policies.
const (
	//ds:def id=idempotencyoptional-4p96k58e owner=@khanakia stability=stable
	IdempotencyOptional IdempotencyPolicy = "optional" // honoured when present (the default)
	//ds:def id=idempotencyrequired-g889m7p8 owner=@khanakia stability=stable
	IdempotencyRequired IdempotencyPolicy = "required" // an enqueue without a key fails
	//ds:def id=idempotencyoff-n73f93jz owner=@khanakia stability=stable
	IdempotencyOff IdempotencyPolicy = "off" // keys are ignored
)

// NoCap is CapFor's answer for a bucket MaxRunsOf leaves without a cap.
// A store never reserves such a bucket for a waiting run: the rule that a
// waiting run is not overtaken on its keys (ConcurrencyLimit) guards a run
// against starving for room, and a bucket without a cap always has room,
// so a run that waits on another key keeps no one off this one.
//
//ds:def id=nocap-3vh8xq5p owner=@khanakia stability=stable
const NoCap = int(^uint(0) >> 1)

// CapFor is the cap of the bucket whose key value is key: MaxRuns, or
// MaxRunsOf's answer when it is set (no cap for 0 or less, MaxRuns when it
// fails). Stores call it when they admit runs.
//
//ds:def id=concurrencylimit-capfor-7mq2wk9d owner=@khanakia stability=stable
func (l ConcurrencyLimit) CapFor(ctx context.Context, key string) int {
	if l.MaxRunsOf == nil {
		return l.MaxRuns
	}
	n, err := l.MaxRunsOf(ctx, key)
	if err != nil {
		return l.MaxRuns
	}
	if n <= 0 {
		return NoCap
	}
	return n
}
