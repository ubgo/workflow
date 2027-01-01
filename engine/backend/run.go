package backend

import (
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// NewRun is a run to create (Backend.Create). The backend saves every field as it
// is. The engine never sets a field that needs an ability the backend does not
// have: it refuses the start instead.
type NewRun struct {
	ID      workflow.RunID // made by the engine; a start sent again has the same
	Flow    string         // the name of its flow
	Key     string         // the app's or the library's name for the run; "": only its id names it
	KeepKey bool           // the key names this run also after it ended, until PruneRequest.KeysBefore
	// Instance is a new id made by the engine. The keys that the run's calls send
	// to other services begin with it.
	Instance string

	// MadeBy is the run that started this one: the parent of a child, or the run
	// whose call used Start; "" for a run started from outside. A kept key of this
	// run is not forgotten before that run may be (PruneRequest.KeysBefore).
	MadeBy workflow.RunID
	// UndoOf is the run that this one undid an effect of, "" for any other run.
	// A Pruner keeps this one as long as that run is there. Package undo makes its runs
	// with RunInline, which says it in journal.BeginRequest.UndoOf.
	UndoOf workflow.RunID

	// LibraryKey says that the library made Key, for a child, a derived start or
	// a tick of a schedule. Such a key alone says what the run is: Create does not
	// compare the input, and keeps the key after the run ended, as with KeepKey.
	LibraryKey bool

	Input   []byte // the start input, as the codec wrote it
	InputFP string // the fingerprint of the input, "<scheme>:<hex>", to compare it without reading it
	Codec   string // the name of the codec that wrote Input
	Writer  string // the flow version and Go type that made Input, for error texts
	KeyHash string // the scheme that hashes every key of this run; it never changes
	Version int    // the version the run is pinned to; 0: the flow's current one, read in the same write
	// FlowDefaults is true for a start through a Ref that names a version. Create
	// then takes the queue from what is saved with the flow for that version,
	// where the run names none, and refuses the start when that version
	// has SkipWhenFull. It does the same for every run with Version 0. For a
	// version it does not know, and for all other runs, it takes nothing.
	FlowDefaults bool
	Dry          bool              // a rehearsal, whose calls do nothing outside
	Label        string            // the name of a rehearsal
	Labels       map[string]string // of the app, for queries: names up to 128 bytes, values up to 1,000
	Source       string            // who started it, such as "webhook"
	// DueAt is when it may start; zero: now. Its whole-run timeout counts from then
	// (RunState.TimeoutFrom), and the backend sets that: journal.Store.Create, which does not
	// know DueAt, counts from the start.
	DueAt time.Time
	Tick  time.Time // the tick of the schedule that starts it; zero: none

	// Signal is delivered to the new run in the same write. nil: none.
	Signal *journal.Record

	// Parent is the call that starts this run as a child; nil: it is no child.
	Parent *journal.Parent
	// KeepDone and DropSignals are choices of the reset that began the parent's
	// attempt (journal.ResetRequest). They matter when the child exists already.
	KeepDone    bool // a done child stays done, and its result is used again
	DropSignals bool // signals the attempt before had taken are not handed out again
	// ParentLease is the lease of the parent's pass. Create returns ErrLeaseLost
	// when it is not the current one any more.
	ParentLease journal.Lease
	// Unfit and Refused are errors found before the write. Unfit: the input does
	// not pass the check of the child's flow. Refused: the child must not start,
	// because an interceptor said no, the backend lacks something it needs, or its
	// limit key failed. The backend decides nothing about them: it hands both to
	// journal.Store.Create in the BeginRequest, together with ParentLease,
	// LeaseOver (the child runs and its lease has ended), Pruned (the run of its
	// kept key is gone) and PinNow (the version of a child whose call names none).
	Unfit   *journal.SavedError // nil: the input fits
	Refused *journal.SavedError // nil: it may start

	// Set only for a backend with CapQueue, CapPriority and CapLimits.
	Queue    string
	Priority int                // a higher one is claimed first; the engine never sends math.MinInt
	Limits   []journal.LimitKey // the keys the start knows, each once; the engine names those of the run's code at the claim (Admission)
}

// Created says what Create did for one NewRun.
type Created struct {
	ID       workflow.RunID     // the new run, or the one the key names
	Existing bool               // the key named a run already, so none was made
	Status   workflow.RunStatus // of the run, after the write
	Pruned   bool               // the run of a kept key is deleted; Status is the one it ended with
	// Stopping is true when the old attempt of a child still runs, so the child was
	// not started again. With no ID, the child this one would replace still runs,
	// and no run was made. The parent asks again when that work has stopped.
	Stopping bool
	// Unstarted is true when a child will never start: it was refused, or its run
	// was pruned. There is no run, and the parent's call has failed.
	Unstarted bool
	// Changes are the status changes of other runs in the same write: a child
	// started again, its own children, the parent.
	Changes []journal.Change
}

// RunRow is what a backend knows of a run, without its history.
type RunRow struct {
	ID         workflow.RunID     // it never changes
	Flow       string             // the name of its flow
	Key        string             // the key it was created with
	KeepKey    bool               // as in NewRun
	LibraryKey bool               // as in NewRun
	Status     workflow.RunStatus // where it is now

	Pin     int // the version whose code runs it
	Version int // the version this generation started on
	PrevPin int // the version the generation before it was pinned to; 0: this is the first

	InputFP       string            // as in NewRun
	KeyHash       string            // as in NewRun
	FirstInstance string            // the Instance of its first generation
	Instance      string            // of this generation; "": the run was pruned and only its key is left
	Generation    int               // from 1; ContinueAsNew begins the next
	Attempt       int               // from 1; a reset begins the next
	Dry           bool              // a rehearsal
	Labels        map[string]string // of the app, for queries
	Tick          time.Time         // the tick of the schedule that started it; zero: none

	// DueAt is when a queued or waiting run is due. Zero: now, for a queued run,
	// or only when a signal comes, for a waiting one.
	DueAt       time.Time
	LeaseEnd    time.Time // of a running run
	Node        string    // the worker that holds a running run
	CancelAsked bool      // somebody asked to cancel it while it runs

	// These belong to a plain job, whose body is one call.
	BodyTries    int  // how often it was tried
	BodyDefinite bool // the last try failed and surely did nothing
	BodyUnsure   bool // some try may have done its work without an answer

	// Declines counts, by call, how often a reset gave the call a new key
	// (journal.ResetRequest.NextKey).
	Declines map[string]int
	NeedsKey []string // the codec or keys a worker lacked, so only one that has them may claim it
	FullKey  string   // the full limit key a queued run waits for; "": none
	// Waits is what the last pass that came to a wait waits for. It stays while
	// the next pass runs, so read it only with Status RunWaiting.
	Waits  []journal.Waiting
	Parent *journal.Parent // nil: it is no child

	Output        []byte              // of a done run, as the codec wrote it
	OutputCodec   string              // the codec that wrote Output
	Err           *journal.SavedError // why it failed, changed or was cancelled; nil: no error
	Progress      []byte              // the last value the flow published, as the codec wrote it
	ProgressCodec string              // the codec that wrote Progress
	Records       int                 // how many calls and signals this attempt has saved
	Created       time.Time           // when Create made it, by the backend's clock
	Ended         time.Time           // zero: it has not ended
	Queue         string              // as in NewRun, or the default of the version it was started on; it never changes
	Priority      int                 // as in NewRun; it never changes
	Source        string              // as in NewRun
	// ChangedBy is the child that made this run changed; "" when its own code did.
	ChangedBy workflow.RunID
}
