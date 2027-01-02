package journal

import (
	"context"
	"fmt"
	"time"
)

// FlowMarker is the context key under which a flow's Ctx, and every context
// derived from it outside a call, answers. With such a context a host refuses
// its methods that change something: they are not saved calls, so every pass
// would make them again. Only the body of a plain job, which is one call
// itself, may make them.
type FlowMarker struct{}

// PassRequest is one pass of a flow over its journal, as a host asks for it.
type PassRequest struct {
	Run     RunID                                    // the run the pass is of
	Pass    string                                   // this pass's id (NewPassID), copied onto its notices and CallInfo; never the lease token
	Lease   Lease                                    // each save is made under it
	Journal Journal                                  // where the run is read and its calls are saved
	Begun   Begun                                    // what the lease step said about the run
	Now     time.Time                                // the host's clock at the start of the pass
	Clock   func(context.Context) (time.Time, error) // the host's clock, read when a timer is set; nil: Now
	Grace   time.Duration                            // how long a stopped pass waits for code that is in no call; 0: five seconds
	Codes   Codes                                    // the host's error codes; nil: the built-in ones
	Codec   Codec                                    // the host's codec; nil: JSON
	Starter Starter                                  // starts children; nil: Call and Spawn are refused
	DryRun  bool                                     // a rehearsal: actions run their DryRun; it has to be as Begun.Dry says
	// Replay runs saved results only: no action runs, no signal is taken, and
	// the first write ends the pass (PassReplayed).
	Replay bool
	// Branches forces Go branches to run one at a time, for tests.
	Branches BranchOrder
	// CheckGoroutines fails a run with ErrMisuse when its flow makes a saved call
	// from a goroutine of its own. It costs microseconds per call.
	CheckGoroutines bool
	MaxReclaims     int      // how often one call may be found running after a crash; 0: DefaultMaxReclaims
	Limits          Limits   // of the history; a zero one is its default
	Observe         Observer // gets each record as it is saved; nil: nobody does
	Hooks           []Hooks  // the first Before outermost; After in reverse
	// StandsStill is told when the body is over, but a Go branch of it stands still: for the
	// Grace no call ran and no codec or store worked. The branch may compute for long or be
	// blocked for ever, such as on a channel that the body left open, and nobody can tell which,
	// so the pass goes on and holds its run until the branch ends or ctx does. over is how long
	// the body has been over, err its error or panic, nil without one: nothing saves it before
	// the pass ends. It is told again each time that over has doubled, or after an hour more.
	// When the function panics, the run is given back, as with the other code of a host. nil:
	// nobody is told.
	StandsStill func(over time.Duration, err *SavedError)
}

// BranchOrder says how the Go branches of a pass are scheduled.
type BranchOrder int

const (
	BranchesTogether BranchOrder = iota // as they are started, in parallel
	BranchesForward                     // one at a time, in the order they were started
	BranchesReverse                     // one at a time, the last started first
)

// Limits bound one generation's history, which every pass reads. A new call
// beyond one fails the run. Zero values are the defaults.
type Limits struct {
	Records int   // the calls and waits, not the signals; default DefaultMaxRecords, at most 99,999
	Bytes   int64 // of saved outputs; default DefaultMaxBytes
}

// The Limits of a host that sets none.
const (
	DefaultMaxRecords = 20_000
	DefaultMaxBytes   = 32 << 20
)

// DefaultMaxReclaims is the PassRequest.MaxReclaims of a host that sets none.
const DefaultMaxReclaims = 5

// PassEnd is how a pass ended.
type PassEnd string

const (
	PassDone      PassEnd = "done"      // the body returned its result
	PassFailed    PassEnd = "failed"    // the run failed, and only an operator makes it go on
	PassChanged   PassEnd = "changed"   // the code does not fit the history
	PassWaiting   PassEnd = "waiting"   // parked, on what PassResult.Waiting says
	PassAgain     PassEnd = "again"     // a plain job tries again at WakeAt
	PassContinued PassEnd = "continued" // ContinueAsNew
	PassCancelled PassEnd = "cancelled" // the host cancelled the pass
	PassLost      PassEnd = "lost"      // stopped, or the lease, the store or the codec failed: the run is given back
	PassReplayed  PassEnd = "replayed"  // a replay reached the end of its history
)

// PassLeft is how a pass ended, on the one notice that ends it. There is
// exactly one Left per pass id (Observed.Pass): a pass's running notice is
// followed by exactly one notice with Left set and the same Pass. Two passes
// of one run may overlap (a pass whose lease was lost can still be running
// while another claims the run), so the rule holds per pass id, not per run.
// A record notice and a status change made outside a pass (a start, an
// operator's call, a timeout found before the pass) never have it.
type PassLeft string

const (
	// PassSettled: the pass wrote how it ended; Status is what it wrote, and
	// Err, Call and Code are set as on any status notice.
	PassSettled PassLeft = "settled"
	// PassGaveBack: the run was handed back unsettled (a codec without its
	// key, a store error that may last, a panic in host code, an Observer
	// that panicked on the running notice), or its lease ran out before the
	// body began, or it took the end of a child that was reset since; it is due
	// again later, or now in those last two cases.
	PassGaveBack PassLeft = "gave back"
	// PassStopped: the host stopped the pass (its ctx ended); the run was
	// handed back, due now.
	PassStopped PassLeft = "stopped"
	// PassLeaseLost: another pass may hold the run; this one wrote nothing.
	PassLeaseLost PassLeft = "lease lost"
	// PassSettleFailed: the write that ends the pass failed; the run comes
	// back when its lease ends.
	PassSettleFailed PassLeft = "settle failed"
)

// PassResult is how one pass ended.
type PassResult struct {
	End      PassEnd     // how the pass ended
	Output   []byte      // done: the result, through the codec
	Codec    string      // the name of the codec that wrote Output
	Writer   string      // the version and Go type that wrote Output
	Err      error       // why it ended so; nil when it is done, waits or continues
	Saved    *SavedError // Err as it is saved
	WakeAt   time.Time   // the earliest timer (zero: a signal only)
	Waiting  []Waiting   // waiting: what it parked on
	Anchor   string      // failed: the failed call the error wraps, else the last failed one
	Reached  []string    // the records the pass reached, in order
	Continue *Continue   // continued: the next generation
	Progress []byte      // the last value the body published, through the codec; nil: none
	// ProgressCodec is the name of the codec that wrote Progress.
	ProgressCodec string
	Unread        []*SavedError // done or continued: errors of Go branches that the body never asked for with Get; the host logs them
	NeedsKey      []string      // with PassLost: the codec or key this host lacks to read or match the run (Settlement)
	// How often the body of a plain job was tried and how often it snoozed, this
	// pass included.
	BodyTries, BodySnoozes int
	BodyDefinite           bool // its last try failed with a definite no
	BodyKeyed              bool // it read its key, so its provider can match a repeat
	BodyUnsure             bool // the body began, saved no call and never read its key (Settlement)
	Began                  bool // the body was called
	// LeftAfter is the Grace after which code of the flow was left at work, when the pass ended
	// on a fault or a stop, or its body parked; 0: none was. It is code in no call, or, when the lease was lost,
	// maybe a call. The host logs it.
	LeftAfter time.Duration
}

// Settlement is the store write that ends the pass. Lost and replayed
// passes settle nothing and give the run back.
func (r PassResult) Settlement(run RunID, now time.Time) Settlement {
	s := Settlement{
		Run:           run,
		Now:           now,
		Output:        r.Output,
		Codec:         r.Codec,
		Writer:        r.Writer,
		Err:           r.Saved,
		DueAt:         r.WakeAt,
		Waits:         r.Waiting,
		Anchor:        r.Anchor,
		BodyTries:     r.BodyTries,
		BodySnoozes:   r.BodySnoozes,
		BodyDefinite:  r.BodyDefinite,
		BodyKeyed:     r.BodyKeyed,
		BodyUnsure:    r.BodyUnsure,
		Unbegun:       !r.Began,
		Progress:      r.Progress,
		ProgressCodec: r.ProgressCodec,
	}
	switch r.End {
	case PassDone:
		s.Status = RunDone
	case PassFailed:
		s.Status = RunFailed
	case PassChanged:
		s.Status = RunChanged
	case PassCancelled:
		s.Status = RunCancelled
	case PassWaiting:
		s.Status = RunWaiting
	case PassAgain:
		s.Status, s.Err, s.BodyErr = RunQueued, nil, r.Saved
	case PassContinued:
		s.Status, s.Continue = RunQueued, r.Continue
	default:
		s.Abandon, s.NeedsKey = true, r.NeedsKey
	}
	return s
}

// Waiting is one thing a parked pass waits for.
type Waiting struct {
	Kind   Kind      `json:"kind"`             // of the call that waits; do or run: it waits for its next try
	Key    string    `json:"key"`              // of its record
	Signal string    `json:"signal,omitempty"` // the signal it takes, a group's own one too
	Child  string    `json:"child,omitempty"`  // a Call: the child's run key
	Until  time.Time `json:"until,omitzero"`   // its timer or deadline; zero: none
	Try    int       `json:"try,omitempty"`    // a backoff: the try that comes next, from 1
	Tries  int       `json:"tries,omitempty"`  // a backoff: the most its policy allows; 0: it sets no number, or the pass left the branch of the call behind
}

// Starter starts the children of a Call or Spawn. A request made again (a
// crash between starting them and saving the call) finds the children it
// started and starts none twice.
//
// An error is the store's: the parent is given back and asks again. A child
// that will never start is no error: the parent gets a failed end for it, as it
// gets the end of any child. ErrStopping is for one that cannot start yet.
type Starter interface {
	// StartChildren starts the children of a Call or Spawn, or finds those it
	// started before. With no Items it sends the group's Done at once.
	StartChildren(ctx context.Context, req SpawnRequest) error
	// CancelChild asks a child to stop: its Call, the record at call, timed out.
	// A child that a later attempt of the parent started again under the same
	// key answers to another record and is left alone.
	CancelChild(ctx context.Context, child ChildRef, call Address) error
}

// Driver is an optional interface of a Starter that runs children in the
// caller's process: a pass calls it for a saved Call or Spawn whose children
// may not have ended, since nothing else will run them.
type Driver interface {
	// DriveChildren gives each child that has not ended another turn. It gets the
	// request StartChildren got, and starts nothing twice.
	DriveChildren(ctx context.Context, req SpawnRequest) error
}

// SpawnRequest is a Call or a Spawn as the host sees it.
type SpawnRequest struct {
	Parent      RunID             // the run that makes the call
	Lease       Lease             // of the pass that makes the start
	Address     Address           // of the call's record: where the children's ends go
	Child       Child             // the flow the children run
	Call        bool              // one child whose end goes to the Call's own slot
	Each        bool              // ReportEach
	Counts      bool              // CountsOnly
	Detached    bool              // the children go on when the parent ends
	Queue       string            // where the children wait; "": their flow's own queue
	Writer      string            // who built the inputs
	Items       []SpawnItem       // one for each child, in the order of the list
	Until       time.Time         // a Call's deadline
	DryRun      bool              // the children are rehearsals, as the parent is
	KeepDone    bool              // the choices of the reset that began the parent's attempt
	DropSignals bool              // as KeepDone
	KeyHash     string            // the parent's hash scheme, which the children's keys keep
	ParentTags  map[string]string // the parent's labels
}

// SpawnItem is one child to start.
type SpawnItem struct {
	Key      string // the child's run key
	Identity string // Key without its decline suffix
	Input    []byte // the canonical input, plain
}

// Child is the flow a child run executes, as the host needs it.
type Child interface {
	Name() string // the flow's name
	Version() int // the version its runs start on; 0: it names none
}

// Codes is the host's table of error codes, a *workflow.ErrorCodes.
type Codes interface {
	// Code is the code err is saved under, several joined with "+"; "" for none.
	Code(err error) string
}

// CallInfo describes a try of a call that really runs. It never carries the
// input, and its Labels are a copy, so a hook cannot change what the journal
// compared or keeps.
type CallInfo struct {
	Run    RunID             // the run the call is of
	Pass   string            // the pass the try runs in (PassRequest.Pass)
	Key    string            // "charge#0"
	Kind   Kind              // KindDo or KindRun
	Action string            // a Do's action name
	Try    int               // from 0
	Labels map[string]string // the run's
}

// Hooks watch every try of a call (Do, Run) that really runs: a span, a log, a
// metric. They are watch-only: a hook never refuses, holds, delays or fails a
// try, and never changes its deadline or cancellation; a rate limit or a
// permission check is flow code before the call (lib/ratelimit, lib/guard). A
// job's body has none: run-level spans and reports use the Observer's run
// status events. They never run when a pass returns a saved result, and they
// never run the call: the core runs each try once itself.
//
// Before runs first, before the try is marked running. The ctx it returns gives values only:
// the try's ctx takes Value from it (the core's own keys and the context package's cancel
// lookup stay the core's), while Deadline, Done, Err and the cause stay the core's; nil keeps
// the ctx. After runs exactly once for every try whose Before ran, unless the process dies in
// it, the last hook first, when the try ends and before the core saves its end or parks: it
// watches how the try ended. Either may be nil. A hook's panic is recovered and changes
// nothing (a Before that panicked leaves the ctx as it got it); the host reports it
// (RunInline raises the first one once the run is settled). Calls in branches are tried side
// by side, so both may be called by several goroutines at once.
type Hooks struct {
	// Before runs before each try. Its ctx gives the try values, nothing else.
	Before func(ctx context.Context, c CallInfo) context.Context
	// After runs once for each Before, with the ctx the Befores made.
	After func(ctx context.Context, c CallInfo, r CallResult)
}

// CallResult is how a try ended, as After sees it. It holds nothing the
// journal keeps.
type CallResult struct {
	// Err is nil when the try succeeded. After the last try it says of the call what the
	// flow hears: workflow.IsPermanent is false when an earlier try may have acted.
	Err error
	// Snoozed: the try returned workflow.Snooze. It runs again later, is not
	// counted and is no failure; Err then carries the built-in code "snooze". It is false
	// when the call fails all the same: Permanent around the Snooze, or one snooze too many.
	Snoozed bool
}

// Observed is one thing an Observer sees: a record as it was saved, or a
// change of the run's status (Status set, Record zero).
type Observed struct {
	Run RunID // the run the notice is of
	// Pass is the id of the pass that sent the notice (PassRequest.Pass): its
	// running notice, its records, its continued notice and its end. It is ""
	// on a notice no pass sent (a run created, Cancel, Resume, Reset), so a
	// pass's cancelled end and Cancel's own notice are told apart.
	Pass       string
	Flow       string    // the name of its flow
	Version    int       // of the body that ran the pass, else the run's pin; 0: created on the flow's current version
	Instance   string    // the instance id of the generation
	Generation int       // the generation the notice is of, from 1 (ContinueAsNew starts the next)
	Attempt    int       // the attempt the notice is of, from 1 (a reset starts the next)
	Next       string    // with status continued: the next generation's instance id
	Record     Record    // never the input, in any form
	Status     RunStatus // what the run became; "" with a record, and at the end of a pass that wrote none
	Err        error     // with a status: why the run ended so, rebuilt from its saved form
	// With a status: Err's failed-call key ("" when the flow's own error or a
	// panic ended the run) and its codes, the same as workflow.RunError's.
	Call string
	Code string // joined with "+"; "" for none
	// Left is set on the one notice that ends a pass, and only there: what
	// became of the pass whose running notice came before it.
	Left PassLeft
}

// FromCall reports whether a failed call ended the run.
func (o Observed) FromCall() bool { return o.Call != "" }

// Observer sees every record a pass saves and every change of a run's
// status, at most once each: a crash between the save and the notice loses
// that notice, so a copy that must be complete reads the journal too. The
// notices of one pass come in order, but for those of calls in branches
// (workflow.Go): each branch tells its own in order, and two may tell at the
// same moment. Across passes there is no order: who woke a run may tell "queued"
// after the next pass told "done", so the last notice is not the run's status.
//
// It may be called by several goroutines at once, so what it writes to needs a
// lock. It must not block.
type Observer func(o Observed)

// ReplayEnd ends a replay: the code made a call the history has no record of,
// or the body of a plain job asked the host for something, which no history
// tells. A call that is saved and not finished parks the replay instead.
type ReplayEnd struct {
	Key  string // the call's key; for kind body, what the job asked for
	Kind Kind   // body: a plain job
}

// Error names the call.
func (e *ReplayEnd) Error() string {
	return fmt.Sprintf("workflow: the replay reached the end of the history at %s (%s)", e.Key, e.Kind)
}

// ChangedCallError says that the code makes another call than the one saved under
// Key. The run stops as changed. Err is the whole error in words, and what it
// matches.
type ChangedCallError struct {
	Key string // of the saved call
	Err error  // never nil
}

// Error is the text of Err.
func (e *ChangedCallError) Error() string { return e.Err.Error() }

// Unwrap is Err.
func (e *ChangedCallError) Unwrap() error { return e.Err }

// LimitKey is one concurrency limit of one run, as an engine admits it.
type LimitKey struct {
	Key                 string // the text LimitBy made; every flow that makes the same one shares it
	Max                 int    // how many runs may hold it at once, unless the backend has another number set for it
	ReleaseWhileWaiting bool   // the slot is free while the run waits
	SkipWhenFull        bool   // a start that finds the limit full makes no run
}
