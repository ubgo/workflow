package backend

import (
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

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
	// FlowDefaults: a Ref with a version makes this run. Create gives it the
	// queue and the priority the flow row keeps for that version, where it names
	// none, and refuses it when that version has SkipWhenFull, all as for Version
	// 0. A version the row does not know has none. Create sets it for no other run.
	FlowDefaults bool
	Dry          bool   // a rehearsal
	Label        string // a rehearsal's name
	Labels       map[string]string
	Source       string    // who started it
	DueAt        time.Time // a delayed start; zero: due now
	Tick         time.Time // the schedule tick that starts it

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
	// decision (Store.Create): the backend hands them over in the
	// BeginRequest, with ParentLease, LeaseOver (the child is running and its
	// own lease has run out), Pruned (its kept key's run is gone) and PinNow
	// (the version of a child whose call names none), and judges nothing.
	Unfit   *journal.SavedError
	Refused *journal.SavedError

	// Set only on a backend with CapQueue, CapPriority and CapLimits.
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
	// DueAt is when a queued or waiting run is due. Zero: now, for a queued run,
	// or only when a signal comes, for a waiting one.
	DueAt        time.Time
	LeaseEnd     time.Time // running: when its lease ends
	Node         string    // running: the node that holds it
	CancelAsked  bool
	BodyTries    int
	BodyDefinite bool // the last try of a plain job's body was a definite no
	BodyUnsure   bool // an earlier try of it may have acted, and no later answer settles that
	Declines     map[string]int
	NeedsKey     []string
	FullKey      string // queued: the full limit key it waits for, "" for none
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
