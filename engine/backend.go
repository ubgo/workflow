package engine

import (
	"context"
	"database/sql"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Backend stores and claims runs; every rule of a run's life lives in the
// engine and the pass (design 6.2). It is the whole interface a new storage
// technology implements: 15 methods, the 5 of the journal plus 10 for runs.
// Everything else a backend may do is an optional ability (Lister, Mover,
// Limiter, Scheduler, ...): an interface of its own that the engine finds by a
// type assertion, so it can be added later without breaking any backend. The
// backend conformance suite (engine/backendtest) defines the behaviour.
//
// A backend shares no memory with its caller: what it is given it copies
// before it returns, and what it answers is the caller's to keep and change.
//
// Every write under a lease (Put, Reset, Settle, Renew, Limiter.Admit) is
// refused with ErrLeaseLost, and changes nothing, unless the lease is the
// run's current one. A pass's lease is current until another holder takes the
// run; an operator's only until its time is up by the backend's clock, though
// nobody took the run since.
type Backend interface {
	journal.Journal // 5: Snapshot, Put, Reset, Deliver, Input

	// Now is the backend's own clock: now() in SQL. Lease ends and due times
	// are compared against it, never a node's clock.
	Now(ctx context.Context) (time.Time, error)

	// Create inserts runs, all of them or none: the runs of one call are one
	// transaction, so when one of them is refused the call returns its error
	// and no Created, nothing of the others is kept, and their keys are free.
	//
	// A (flow, key) that names a run is returned as it is (Created.Existing)
	// when the key is the author's and the run's start input matches, and as
	// journal.ErrKeyConflict when it does not. A run holds its key until it is
	// done or cancelled, a done one also while an operator's lease on it is
	// live, and for good under KeepKey. A key the library made
	// (NewRun.LibraryKey: a child, a derived start, a schedule tick) holds its
	// own identity, so Create compares no input for it, and keeps it after its
	// run ends: a Create repeated after a crash returns the run it made, even
	// one that has ended, and never makes it twice. A kept key whose run was
	// pruned is returned as pruned with its kept final status, and nothing is
	// created; an author's key still compares the start input, by the
	// fingerprint kept with the key, so a repeat is told apart from another
	// request (ErrKeyConflict).
	//
	// A NewRun with a Parent whose key names a child that exists is the
	// child's start again for its parent's call made after the parent's
	// reset: in the same write the child begins its next attempt from its
	// start, at the place the NewRun gives it (journal 4.7). With KeepDone a
	// child that ended done is not started again: its saved end is delivered
	// to the new record. A child still running is returned as running and is
	// not taken over (Created.Status says so); the parent's call parks.
	//
	// Version 0 pins the run to the flow row's current version, read in the
	// same write (a Ref start or a schedule tick). Nothing ever replaces the
	// start input of a run.
	Create(ctx context.Context, runs ...NewRun) ([]Created, error)

	// Claim takes up to Max due runs of the served flows whose pinned version
	// the worker has a body for (journal.Takes), and gives each a new lease
	// valid until Now()+Lease. It never rewrites the pin: Claimed.Body says
	// which body runs the pass. It takes only runs whose RunRow.KeyHash is in
	// Holds as "hash:<id>" and every value of whose RunRow.NeedsKey is in Holds,
	// and never a run that is not due, or that an operator holds: when an
	// operator's lease ends by itself the run is as it was, its due time
	// included. It takes them by priority, then due time. A run found running
	// with an ended lease counts a reclaim on each record it left running. The
	// claim records the node and the versions it serves on the flow row (at most
	// once per quarter of LiveWithin); Max 0 hands out nothing.
	//
	// First, every claim, Max 0 included, ends the runs it finds running with an
	// ended lease and a cancel request: they settle cancelled without a body, as
	// Cancel would end them now. Nothing about the worker or the run is asked
	// for it, neither flow, version, queue, key nor pause, since no such worker
	// may ever come back and a parent may wait for the end. They are not
	// returned and do not count against Max. A backend may bound how many it
	// ends in one claim.
	//
	// It answers the runs it ended itself, a run whose worker died before it
	// saw its cancel request, and what their end changed (design 6.2.2).
	Claim(ctx context.Context, req ClaimRequest) ([]Claimed, []journal.Change, error)

	// Versions counts live runs (not done, not cancelled; failed and changed
	// count, since they can be resumed) per flow and pinned version, in one
	// grouped read, with whether a node live within the request's window
	// serves that version and the due time of its oldest due run.
	Versions(ctx context.Context) ([]VersionCount, error)

	// Renew extends one pass's lease to Now()+d and reports whether the run
	// has a cancel request; ErrLeaseLost when another holder has it. The same
	// write refreshes the claiming node's time on the flow row.
	Renew(ctx context.Context, run workflow.RunID, lease journal.Lease, d time.Duration) (cancel bool, err error)

	// AcquireForOperator takes a lease on a run that is not running a pass
	// (queued, waiting, failed, changed, or done for a reset), so an operator
	// changes it under a lease like a worker would. Journal.Reset ends the
	// change and the lease in its own write; any other operator change ends
	// with Settle under that lease. A running run is refused with
	// ErrLeaseLost, as is one another operator holds, a cancelled one with
	// ErrRunEnded, and a done run whose key another run holds now (a live one,
	// or one that keeps it for good) with ErrExists; a later run of the key
	// that has ended and let it go is no reason to refuse.
	//
	// The operator holds a done run's key for the reset, so a start of the key
	// meanwhile finds that run and never makes a second one. The lease ends by
	// itself after five minutes: then the key is free again, claims may take
	// the run when it is due, and the operator's late writes are refused.
	AcquireForOperator(ctx context.Context, run workflow.RunID) (journal.Lease, error)

	// Settle ends a pass under its lease: done, failed, changed, cancelled,
	// queued again at a time (a plain job's next try), waiting, a Continue, or
	// Abandon (given back, due now or at the settlement's DueAt, no reclaim
	// counted). A Continue's Target and ContinueFrom are filled by the backend
	// from the flow row in the same write: the current or ramp version, and the
	// ContinueFrom that every live node serving it declares (0 when one declares
	// none). "Waiting" becomes "due now" when the run's wake flag was set during
	// the pass. A child's end is delivered to its parent in the same write
	// (journal 4.7, 4.8). A run asked to cancel while the pass ran settles
	// cancelled unless it finished done. A run that settles failed, changed or
	// ended gives back its limit slots in the same write, and so does every
	// other run that write stops (a parent its changed child stops, a child
	// cancelled with its parent), whichever call stopped it; a run that parks
	// gives back the slots whose limit has ReleaseWhileWaiting. A stale lease
	// changes nothing (ErrLeaseLost).
	//
	// It answers every run whose status the write changed, this one with the
	// status it wrote, which a cancel request, a signal or a changed child
	// may make another than the one asked for (design 6.2.2).
	Settle(ctx context.Context, lease journal.Lease, s journal.Settlement) ([]journal.Change, error)

	// Get reads a run row, by id, or by flow and key (the run that holds the
	// key now, or the kept key's run). A kept key whose run was pruned reads,
	// by id or by key, as a row with only its id, flow, key, InputFP and kept
	// final status.
	Get(ctx context.Context, ref workflow.RunRef) (RunRow, error)

	// Resume makes a changed or failed run due again as it stands, nothing
	// moved (a plain job is refused with ErrMisuse). Resuming a
	// failed child whose end its parent has not taken withdraws that end in
	// the same write; once the parent took it, ErrMisuse. Resuming a child
	// makes a parent it marked changed due too, in the same write. A run made
	// due again, that parent included, wins its limit slots at its next Admit
	// like any other: it held none while it stood stopped.
	Resume(ctx context.Context, id workflow.RunID) ([]journal.Change, error)

	// Cancel ends a queued, waiting, failed or changed run at once (cancelled;
	// its key is free again unless kept). A running run only gets a cancel
	// request: status, lease and key stay until the pass stops and settles,
	// or its lease ends and the next claim settles it cancelled without the
	// body. A repeated Cancel of a running run that has the request returns
	// nil. A done or cancelled run is refused (ErrRunEnded).
	//
	// The answer holds the run as cancelled only when this call's own write
	// ended it, and every other run that end changed (design 6.2.2).
	Cancel(ctx context.Context, id workflow.RunID) ([]journal.Change, error)
}

// NewRun is a run to create (Backend.Create). The backend stores every field
// it is given and never changes them; a field whose Capability the backend
// lacks is never set (the engine refuses the start instead).
type NewRun struct {
	ID       workflow.RunID
	Flow     string
	Key      string // "": the run is keyed by its own id
	KeepKey  bool   // the author's key names the run for good, not only while it lives
	Instance string // the instance id the engine made: the base of every key of the run

	// MadeBy is the run whose call, or whose body, makes this one: a child's
	// parent, or the run an action that called Start belongs to; "" for none.
	// Its kept key outlives that run (Pruner).
	MadeBy workflow.RunID

	// LibraryKey: the library made Key (a child, a derived start, a tick). It
	// holds its own identity: Create compares no input and keeps it forever.
	LibraryKey bool

	Input   []byte // the start input, through the codec: the run's identity
	InputFP string // its fingerprint, "<scheme>:<hex>"
	Codec   string // the codec that wrote Input
	Writer  string // the flow version and Go type that built Input
	KeyHash string // the hash scheme of every key of the run, fixed here
	Version int    // the pin; 0: the flow row's current version, read in the write
	Dry     bool   // a rehearsal
	Label   string // a rehearsal's name
	Labels  map[string]string
	Source  string    // who started it
	DueAt   time.Time // a delayed start; zero: due now
	Tick    time.Time // the schedule tick that starts it

	// Signal is a first signal, kept in the same write (WithSignal).
	Signal *journal.Record

	// A child run: the call that starts it, and the choices of the reset that
	// began the parent's attempt, used when the child is started again.
	Parent      *journal.Parent
	KeepDone    bool
	DropSignals bool
	// ParentLease is the lease of the parent's pass that starts this child: a
	// start is a write of that pass, and a late one is ErrLeaseLost.
	ParentLease journal.Lease
	// Refused: this child will never start (a start interceptor's no, an
	// ability the backend lacks, a limit key that fails); Unfit: its input does
	// not pass its flow's check. What either comes to is journal.Store's
	// decision (Store.Create, design 6.2.3): the backend hands them over in the
	// BeginRequest, with ParentLease, LeaseOver (the child is running and its
	// own lease has run out), Pruned (its kept key's run is gone) and PinNow
	// (the version of a child whose call names none), and judges nothing.
	Unfit   *journal.SavedError
	Refused *journal.SavedError

	// Reserved: set only on a backend with CapQueue, CapPriority, CapLimits.
	Queue    string
	Priority int
	Limits   []journal.LimitKey
}

// Created is what Create made or found.
type Created struct {
	ID       workflow.RunID
	Existing bool               // the key named a run already
	Status   workflow.RunStatus // the run's status after the write
	Pruned   bool               // a kept key whose run is gone: Status is its kept final status
	// Stopping: work of the child's old attempt still runs, or, with no ID, of a
	// child that this one would replace: no run was made. Ask again when the
	// parent is due.
	Stopping bool
	// Unstarted: a child that is not started, for good (refused, or its run
	// pruned): no run, and the parent's call has its failed end.
	Unstarted bool
	Changes   []journal.Change // of runs that existed: a child started again, its children, its parent
}

// ClaimRequest names what a worker can run.
type ClaimRequest struct {
	Node string // the worker's node id
	// Manual makes a flow row this claim creates start in manual mode
	// (ManualVersions); a row that exists keeps its mode.
	Manual bool
	Flows  map[string]ServedFlow // by flow name
	Max    int                   // 0: only record the node
	Lease  time.Duration         // the new leases end at Now()+Lease
	Holds  []string              // "codec:<name>", "seal:<id>", "hash:<id>"
	// LiveWithin is how recent a node's claim or renewal must be to count as
	// live (fleet mode, Versions).
	LiveWithin time.Duration
	Queues     []string // reserved: set only on a backend with CapQueue
}

// ServedFlow is what a worker serves of one flow: its bodies.
type ServedFlow struct {
	Versions []ServedVersion
	// Since is when the worker started, by the backend's clock: it orders
	// builds, so the defaults a version keeps on the flow row are those of
	// the worker that started last, never replaced by an older one's.
	Since time.Time
}

// ServedVersion is one body of a flow and its defaults, kept on the flow row
// per version (a Ref start reads the current version's).
type ServedVersion struct {
	Version      int
	UpgradeFrom  int // 0: none
	ContinueFrom int // 0: none
	Queue        string
	Priority     int
	Timeout      time.Duration
	SkipWhenFull bool
}

// Body is the version of the body in f that runs a run pinned to pin, and
// false when none does: the same version first, else the lowest version that
// upgrades from pin.
func (f ServedFlow) Body(pin int) (int, bool) {
	best, ok := 0, false
	for _, v := range f.Versions {
		if v.Version == pin {
			return pin, true
		}
		if journal.Takes(pin, v.Version, v.UpgradeFrom) && (!ok || v.Version < best) {
			best, ok = v.Version, true
		}
	}
	return best, ok
}

// Claimed is a run a worker now holds.
type Claimed struct {
	Row   RunRow
	Lease journal.Lease
	Body  int           // the version of the body that runs this pass
	Begun journal.Begun // what the pass is told about its run
}

// VersionCount is how many live runs of a flow are pinned to one version.
type VersionCount struct {
	Flow      string
	Pin       int
	Runs      int       // the runs that have not ended
	Failed    int       // of Runs: failed, waiting for a person
	Changed   int       // of Runs: stopped by a body that no longer fits, waiting for a person
	Served    bool      // a node live within LiveWithin serves this version
	OldestDue time.Time // the due time of its oldest due run; zero: none due
}

// RunRow is a run's row.
type RunRow struct {
	ID            workflow.RunID
	Flow          string
	Key           string // the key it was created with
	KeepKey       bool
	LibraryKey    bool
	Status        workflow.RunStatus
	Pin           int // the version whose body runs it
	Version       int // the version the current generation started on
	PrevPin       int
	InputFP       string
	KeyHash       string
	FirstInstance string
	Instance      string
	Generation    int
	Attempt       int
	Dry           bool
	Labels        map[string]string
	Tick          time.Time
	DueAt         time.Time // queued or waiting: when it is due; zero: now (queued) or a signal only (waiting)
	LeaseEnd      time.Time // running: when its lease ends
	Node          string    // running: the node that holds it
	CancelAsked   bool
	BodyTries     int
	BodyDefinite  bool // the last try of a plain job's body was a definite no
	BodyUnsure    bool // an earlier try of it may have acted, and no later answer settles that
	Declines      map[string]int
	NeedsKey      []string
	FullKey       string // queued: the full limit key it waits for, "" for none
	// Waits is what the last pass that parked the run waits for. It stays set
	// while the next pass runs: read it with Status RunWaiting.
	Waits       []journal.Waiting
	Parent      *journal.Parent
	Output      []byte // done
	OutputCodec string
	Err         *journal.SavedError
	Progress    []byte
	Records     int // records and kept signals of the current attempt
	Created     time.Time
	Ended       time.Time
	Queue       string
	Priority    int
	Source      string
	ChangedBy   workflow.RunID // changed: the child that stopped it, "" when its own code did
}

// Lister is the optional ability CapLive names: the replay gate's sample.
type Lister interface {
	// Live lists up to n runs of a flow pinned to a version that have not
	// ended (the runs Versions counts), by run id.
	Live(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error)
	// Done lists up to n runs of a flow pinned to a version that ended done
	// and are not pruned, the last ended first. It is asked once a release, so
	// it may read all of them.
	Done(ctx context.Context, flow string, pin, n int) ([]workflow.RunID, error)
}

// Mover is the optional ability CapMove names: an operator's Move.
type Mover interface {
	// Move pins a run that has not ended to another version: that version's
	// body runs its next pass. A done or cancelled run is ErrRunEnded. A run
	// that waits for a full limit key is claimable again: the new body may
	// name other keys, or none.
	Move(ctx context.Context, id workflow.RunID, version int) error
}

// Viewer is the optional ability CapView names: a whole run with its
// history, for Export and the run page.
type Viewer interface {
	View(ctx context.Context, id workflow.RunID) (journal.View, error)
}

// Acquirer is the optional ability CapAcquire names: push dispatch.
type Acquirer interface {
	// Acquire claims one named run, as Claim would, in one write; false when
	// it is not due or not served.
	Acquire(ctx context.Context, run workflow.RunID, req ClaimRequest) (Claimed, bool, []journal.Change, error)
}

// RunQuery selects runs.
type RunQuery struct {
	Flow     string
	Statuses []workflow.RunStatus
	Labels   map[string]string
	After    workflow.RunID // a page starts after this id
	Limit    int
	// EndedBefore, when set, keeps only runs whose end time is set and before
	// it: a run with no end time never matches (admin's checked prune reads
	// only its candidates).
	EndedBefore time.Time
}

// RunPage is one page of a query.
type RunPage struct {
	Runs []RunRow
	Next workflow.RunID // "": the last page
}

// Querier is the optional ability CapQuery names.
type Querier interface {
	Query(ctx context.Context, q RunQuery) (RunPage, error)
	// CancelMatching cancels up to Limit matching runs, each as Cancel does,
	// and answers how many it cancelled or asked to cancel. A matching run
	// that ended, or that has the request already, is passed over and takes
	// no place in the limit, so 0 means nothing is left to cancel. One call is
	// one chunk, and it answers that chunk's status changes.
	CancelMatching(ctx context.Context, q RunQuery) (int, []journal.Change, error)
}

// NodeInfo is one worker process.
type NodeInfo struct {
	Node  string
	Flows map[string][]int // the versions it serves, per flow
	// Bodies are the same versions as the node declared them in its claims
	// (ServedFlow.Versions), so what each upgrades from is known.
	Bodies map[string][]ServedVersion
	Seen   time.Time
}

// NodeKeeper is the optional ability CapNodes names.
type NodeKeeper interface {
	// Heartbeat records that the node lives and what it serves, by the
	// backend's clock (Seen is ignored); a flow with no Bodies is taken from
	// Flows. It changes nothing of a flow itself: mode and current version move
	// with the next claim, which counts the node. What a claim or a renewal
	// wrote less than a quarter of LiveWithin ago need not be written again.
	Heartbeat(ctx context.Context, n NodeInfo) error
	// Nodes lists the nodes seen within the window, by id, each with the flows
	// it was seen on.
	Nodes(ctx context.Context, within time.Duration) ([]NodeInfo, error)
	// Leave forgets a node that stopped cleanly: from now on it is in no list
	// and holds no flow's version back. An unknown node is no error.
	Leave(ctx context.Context, node string) error
}

// FlowVersionOp reads a flow row's versions or changes them.
type FlowVersionOp struct {
	Flow    string
	Change  bool   // false: read only
	Rev     int64  // the revision a change expects (compare-and-set)
	Mode    string // "fleet" or "set"
	Current int
	Ramp    int // a ramp version; 0: none
	RampPct int // the share of new runs the ramp takes, 0 to 100
	By      string
	Reason  string // the operator's, kept in the log
}

// FlowVersions is a flow row's version setting and its log.
type FlowVersions struct {
	Flow    string
	Mode    string
	Current int
	Ramp    int
	RampPct int
	Rev     int64
	Nodes   []NodeInfo
	Log     []VersionChange
}

// VersionChange is one entry of a flow's version log.
type VersionChange struct {
	At      time.Time
	By      string
	Reason  string
	Current int
	Ramp    int
	RampPct int
}

// FlowVersioner is the optional ability CapFlowVersions names.
type FlowVersioner interface {
	// FlowVersion reads a flow's version row or, with Change, writes it when
	// Rev is its revision (else ErrLeaseLost, nothing written) and logs the
	// change with By. Mode "set" takes Current as given; "fleet" makes it the
	// highest version every live node serves, and keeps the current one when
	// no node is live or the live ones share none.
	FlowVersion(ctx context.Context, op FlowVersionOp) (FlowVersions, error)
}

// MoveFilter selects runs of one flow and pin for MoveMatching.
type MoveFilter struct {
	Flow      string
	Pin       int
	NoRecords bool // only runs that saved nothing yet
}

// BulkMover is the optional ability CapMoveMatching names.
type BulkMover interface {
	MoveMatching(ctx context.Context, f MoveFilter, version, n int) (int, error)
}

// Limit is a cap a MaxOf function answers: Max(n), Max(0) or NoLimit.
type Limit struct {
	n     int
	none  bool
	valid bool
}

// Max admits n runs; 0 admits none. A negative n is not a valid Limit.
func Max(n int) Limit { return Limit{n: n, valid: n >= 0} }

// NoLimit admits every run.
var NoLimit = Limit{none: true, valid: true}

// N is the cap and whether there is one.
func (l Limit) N() (n int, capped bool) { return l.n, !l.none }

// Valid reports whether the Limit may be used.
func (l Limit) Valid() bool { return l.valid }

// Admission asks a backend to admit one claimed run under its limit keys.
// The engine computes Keys under the run's lease, after the claim, from the
// body that serves its pin and its generation's input (design 6.8): a claim
// and an Admit are two writes, and a refused Admit gives the run back with no
// try counted. Keys the library reserved (starting with "~", a schedule's
// SkipIfRunning slot) are not in Keys: the backend keeps them from
// NewRun.Limits and admits them with every Admission of the run.
type Admission struct {
	Run   workflow.RunID
	Lease journal.Lease
	Keys  []journal.LimitKey
	// Max is the cap read for a key this claim (engine.MaxOf), written to the
	// key's row before room is checked. A key not in it keeps the cap that
	// SetLimit or an earlier answer stored; else it takes its LimitKey.Max,
	// the LimitBy maximum, which replaces the one an earlier admission wrote:
	// a release that changes the maximum changes the cap, up or down.
	Max map[string]Limit
	// Outside counts holders outside this engine per key (HeldOutside).
	Outside map[string]int
	// RecheckAt: a refused run is passed over by the claim until a slot of
	// the full key is given back, the key's stored cap changes (SetLimit), or
	// RecheckAt passes. The engine sets it to now plus the give-back delay
	// when a MaxOf answers for one of the keys, whose answer is read only at
	// an admission; zero otherwise.
	RecheckAt time.Time
}

// Limiter is the optional ability CapLimits names.
type Limiter interface {
	// SetLimit stores a key's cap: Max(0) runs none, NoLimit every run.
	SetLimit(ctx context.Context, key string, l Limit) error
	// Admit takes a slot of each key for the claimed run, all or none, in one
	// write under its lease. A run that already holds a key's slot keeps it.
	// When a key is full it takes none, gives back the slots the run holds
	// for keys it no longer names, and in the same write gives the run back
	// queued (its lease ends, no try counted) and passes over it at claim
	// until a slot of that key is given back; false. The engine settles
	// nothing after a false.
	// It answers the status changes of that write: a refused run that was
	// asked to cancel ends there.
	Admit(ctx context.Context, a Admission) (bool, []journal.Change, error)
	// Holding counts the runs that name a key and are queued or running, or wait
	// with its slot: a run that gave the slot back while it waits, and failed
	// and changed runs, hold nothing. max is the key's stored cap, or the zero
	// Limit (not Valid) when none is stored yet. It is a reading for an
	// operator; a start is judged by Create alone.
	Holding(ctx context.Context, key string) (n int, max Limit, err error)
	// Holders lists up to n runs that hold a slot of the key now, by run id, and
	// counts all of them.
	Holders(ctx context.Context, key string, n int) ([]RunRow, int, error)
	// Waiters gives, for up to n keys that runs wait for, the first of those
	// runs (RunRow.FullKey is its key). The keys come in an order of the
	// backend's own, from the one after `after`; "" starts at the first. A
	// worker asks it at each housekeeping round, so its cost goes by the keys and
	// not by the runs that wait.
	Waiters(ctx context.Context, after string, n int) ([]RunRow, error)
}

// PauseTarget names a queue or a flow.
type PauseTarget struct {
	Queue string
	Flow  string
}

// Pauser is the optional ability CapPause names.
type Pauser interface {
	SetPaused(ctx context.Context, t PauseTarget, paused bool) error
	Paused(ctx context.Context) ([]PauseTarget, error)
}

// Pruner is the optional ability CapPrune names.
type Pruner interface {
	// Prune deletes up to N final runs (done or cancelled) that ended before
	// Before, with their records; a kept key keeps its row (flow, key,
	// run id, the start input's fingerprint and the final status) until it
	// may be forgotten (KeysBefore). It never deletes a run with no end time
	// (fail-safe: a row whose end is unknown stays), nor a child while its
	// parent's run exists, whatever either's status and age: a parent that is
	// reset asks for its children again. So a tree goes from its root down,
	// and a call that deleted a parent may answer less than N while children
	// are left for the next.
	Prune(ctx context.Context, req PruneRequest) (int, error)
}

// PruneRequest says what one Prune may delete.
type PruneRequest struct {
	Before time.Time // runs that ended before it
	// KeysBefore forgets the kept keys of pruned runs that ended before it
	// (KeptKeys); zero: none. A key the library made for a call or a body
	// (NewRun.MadeBy) is kept while the run that made it exists, and until
	// that run's own end is before KeysBefore: asked for again under a
	// forgotten key, the other run would be made, and pay, a second time.
	KeysBefore time.Time
	N          int // how many runs at most
}

// ScheduleRow is a schedule as the backend keeps it.
type ScheduleRow struct {
	Def      workflow.ScheduleDef
	Hash     string // of the declaration that last wrote it
	Next     time.Time
	Paused   bool
	LastTick time.Time
	LastRun  workflow.RunID
}

// Scheduler is the optional ability CapSchedules names.
type Scheduler interface {
	// PutSchedule writes a schedule declared by code: under a higher
	// Revision it replaces the row; under a lower one it writes nothing;
	// under an equal one with another hash it is ErrMisuse. byOperator
	// changes spec, input or options and never the revision or the hash; of
	// an unknown name it inserts the row, at revision 0 and with no Hash,
	// which any code that declares the name later replaces, revision 0
	// included. A row whose next fire time is due at
	// the write keeps it, so a tick missed while a deploy was under way still
	// follows the misfire policy.
	PutSchedule(ctx context.Context, row ScheduleRow, byOperator bool) error
	// DeleteSchedule and PauseSchedule of an unknown schedule are ErrNotFound.
	DeleteSchedule(ctx context.Context, flow, name string) error
	ListSchedules(ctx context.Context) ([]ScheduleRow, error)
	// FireDue returns schedules due at or before the backend's Now, up to n.
	FireDue(ctx context.Context, n int) ([]ScheduleRow, error)
	// Advance moves a schedule's next fire time from prev to next with a
	// compare-and-set, and keeps the tick and its run on the row (a zero tick
	// keeps the last one): false when another caller moved it first, or the
	// schedule is gone.
	Advance(ctx context.Context, flow, name string, prev, next time.Time, tick time.Time, run workflow.RunID) (bool, error)
	PauseSchedule(ctx context.Context, flow, name string, paused bool) error
}

// TxBackend is the optional ability CapTx names (SQL backends only).
type TxBackend interface {
	// GetTx is Get, read inside the app's transaction: the engine reads nothing
	// on another connection while it starts a run in tx, since a pool the
	// app's transactions have used up would never hand one out.
	GetTx(ctx context.Context, tx *sql.Tx, ref workflow.RunRef) (RunRow, error)
	StartTx(ctx context.Context, tx *sql.Tx, runs ...NewRun) ([]Created, error)
	// The changes both answer are not committed yet: the engine announces none.
	SettleTx(ctx context.Context, tx *sql.Tx, lease journal.Lease, s journal.Settlement) ([]journal.Change, error)
}

// Abilities is an optional interface: a backend that wraps another answers
// for the abilities of the one it wraps (6.2.1).
type Abilities interface {
	Has(c Capability) bool
}

// Capability names an optional ability of a backend.
type Capability string

// The abilities, each one optional interface.
const (
	CapLive         Capability = "live"          // Lister
	CapMove         Capability = "move"          // Mover
	CapView         Capability = "view"          // Viewer
	CapAcquire      Capability = "acquire"       // Acquirer
	CapQuery        Capability = "query"         // Querier
	CapNodes        Capability = "nodes"         // NodeKeeper
	CapFlowVersions Capability = "flow-versions" // FlowVersioner
	CapMoveMatching Capability = "move-matching" // BulkMover
	CapLimits       Capability = "limits"        // Limiter: LimitBy, NewRun.Limits
	CapPause        Capability = "pause"         // Pauser
	CapPrune        Capability = "prune"         // Pruner
	CapSchedules    Capability = "schedules"     // Scheduler
	CapTx           Capability = "tx"            // TxBackend
	CapNotify       Capability = "notify"        // Notifier

	// Reserved for the designed start and claim fields: the backend keeps
	// NewRun.Queue, Priority and Labels, filters claims by queue and orders
	// them by priority. Declared through Abilities.
	CapQueue    Capability = "queue"
	CapPriority Capability = "priority"
	CapLabels   Capability = "labels"
)

// Has reports whether be has the ability c names: a backend with Abilities
// answers for itself (a wrapper for the one it wraps); any other is judged by
// a type assertion.
func Has(be Backend, c Capability) bool {
	if a, ok := be.(Abilities); ok {
		return a.Has(c)
	}
	return Implements(be, c)
}

// Implements reports whether be implements the interface c names. A reserved
// field capability is never implied: it must be declared through Abilities.
func Implements(be Backend, c Capability) bool {
	var ok bool
	switch c {
	case CapLive:
		_, ok = be.(Lister)
	case CapMove:
		_, ok = be.(Mover)
	case CapView:
		_, ok = be.(Viewer)
	case CapAcquire:
		_, ok = be.(Acquirer)
	case CapQuery:
		_, ok = be.(Querier)
	case CapNodes:
		_, ok = be.(NodeKeeper)
	case CapFlowVersions:
		_, ok = be.(FlowVersioner)
	case CapMoveMatching:
		_, ok = be.(BulkMover)
	case CapLimits:
		_, ok = be.(Limiter)
	case CapPause:
		_, ok = be.(Pauser)
	case CapPrune:
		_, ok = be.(Pruner)
	case CapSchedules:
		_, ok = be.(Scheduler)
	case CapTx:
		_, ok = be.(TxBackend)
	case CapNotify:
		_, ok = be.(Notifier)
	}
	return ok
}
