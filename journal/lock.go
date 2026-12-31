package journal

import (
	"context"
	"time"
)

// RunLock is the lease step of a store RunInline runs on: taking a run and
// ending a pass, under the store's own lock.
type RunLock interface {
	// Begin takes a run for one pass (or for an operator's change), creating
	// it when it does not exist. It refuses another start input with
	// ErrKeyConflict, a dry mark that differs with ErrMisuse and a body of a
	// version the run is not pinned to with ErrPinned, and never moves the
	// pin. A run that stopped comes back with its status and no lease, unless
	// the request resumes it; so does a job whose next try is not due yet
	// (queued, with its DueAt).
	Begin(ctx context.Context, req BeginRequest) (Begun, error)

	// Settle ends what Begin began and gives the run back. A stale lease
	// changes nothing (ErrLeaseLost).
	Settle(ctx context.Context, lease Lease, s Settlement) ([]Change, error)
}

// BeginRequest is one Begin. Fields may be added.
type BeginRequest struct {
	Run         RunID
	Flow        string
	Key         string // the run's key; "" when it has none
	Version     int    // the body's version; a new run is pinned to it
	UpgradeFrom int
	Input       []byte // the canonical start input, through the codec
	InputFP     string // its fingerprint: what "the same input" means
	Codec       string // the name of the codec that wrote Input
	Writer      string // who built Input
	KeyHash     string // the hash scheme of every key of a new run
	Dry         bool
	Label       string // a rehearsal's name
	Labels      map[string]string
	Now         time.Time // the host's clock
	// Resume continues a failed or changed run as it stands. A plain job has
	// nothing to continue over and is refused with ErrMisuse.
	Resume bool
	// Overdue takes a plain job between tries although its next one is not
	// due: a Timeout passed, and only a pass can end the run for it.
	Overdue bool
	// Operator takes a lease for a change, not for a pass: a Reset, or a
	// Settle that cancels the run. A run that does not exist is ErrNotFound.
	Operator bool
	// Inline marks a pass of RunInline. While one such pass of this process
	// holds a run, another is refused with ErrLeaseLost: the second would run
	// the calls of the first beside it (design question 40).
	Inline bool
	// Parent is set for a child run: the call that starts it. For a call made
	// again this is how the child starts again: its next attempt, from its
	// start, in the place this call gives it and on Version.
	Parent *Parent
	// KeepDone and DropSignals are the choices of the reset that began the
	// parent's attempt, used when the child is started again.
	KeepDone, DropSignals bool
	// The rest is of a start with Parent, and counts where 6.2.3's table
	// reaches it. ParentLease is the lease of the parent's pass that makes the
	// start; LeaseOver: the child is running and its lease has run out; Refused:
	// this child will never start, and why; Pruned: its key's run is gone;
	// Unfit: its input does not pass its flow's check; PinNow finds the version
	// when Version is 0, in the same write, and is asked only by a row that
	// starts a body.
	ParentLease Lease
	LeaseOver   bool
	Refused     *SavedError
	Pruned      *PrunedChild
	Unfit       *SavedError
	PinNow      func() (version int, err error)
}

// Parent is the call that started a run.
type Parent struct {
	Run      RunID  `json:"run"`
	Address  string `json:"address"`
	Identity string `json:"identity"` // the child's identity, its key without a decline suffix
	Index    int    `json:"index"`
	Size     int    `json:"size"` // the group's size; 0 for a Call
	Each     bool   `json:"each,omitempty"`
	Counts   bool   `json:"counts,omitempty"`
	Detached bool   `json:"detached,omitempty"`
	// Undoing: the call that started the child compensates an effect, or the
	// parent is itself such a run. startChild sets it.
	Undoing bool `json:"undoing,omitempty"`
}

// isUndoing reports whether the run is part of a compensation; one that no call
// started is not.
func (p *Parent) isUndoing() bool { return p != nil && p.Undoing }

// Answers reports whether the child was started by the call at this address: a
// parent's later attempt starts the child again under another one.
func (p *Parent) Answers(call Address) bool { return p != nil && p.Address == call.String() }

// Begun is what a pass is told about its run.
type Begun struct {
	Stopping      bool     // Store.Create: work of the child's old attempt still runs; the parent asks again when it ended
	Unstarted     bool     // no run was started: the parent's call has a failed end (Refused, Pruned)
	Changes       []Change // the status changes the write committed, but for the run it leased or created
	Lease         Lease    // empty when the run had stopped, or is not due
	Status        RunStatus
	DueAt         time.Time // queued: when the next try is due
	Count         int       // records and kept signals; 0: the pass never reads the journal
	Declines      map[string]int
	Instance      string
	FirstInstance string
	Generation    int
	Attempt       int
	Pin           int
	Version       int // the version the current generation started on
	PrevPin       int
	KeyHash       string
	Input         []byte // the current generation's
	Codec         string // Input's
	Writer        string
	Dry           bool
	Labels        map[string]string
	Tick          time.Time
	BodyTries     int
	BodySnoozes   int
	BodyReclaims  int
	BodyStarted   time.Time
	BodyErr       *SavedError // how the job's last try that ended ended, a snooze too; nil: none did
	BodyCut       bool        // a try of the job's body began after that one, and nobody saved how it ended
	TimeoutFrom   time.Time   // what a whole-run timeout counts from
	Key           string      // the run's own key, fixed for its whole life
	KeepDone      bool
	DropSignals   bool
	Output        []byte // when done
	OutputCodec   string
	Err           *SavedError
	Owed          []OwedCall // what earlier attempts gave back, which this one makes again first
}

// Settlement ends a pass, or an operator's lease.
type Settlement struct {
	Run    RunID
	Status RunStatus // done, failed, changed, cancelled, waiting, or queued (a job's next try)
	Output []byte
	Codec  string // the name of the codec that wrote Output
	Writer string // the version and Go type that wrote Output
	Err    *SavedError
	Now    time.Time
	DueAt  time.Time // waiting, queued: when the run is due (zero: on a signal only)
	Waits  []Waiting // waiting: what the pass parked on
	Anchor string    // failed: the call a reset starts from by default
	// A plain job's body: its try and snooze counts, whether its last
	// outcome was a definite failure, and the failed try's error.
	BodyTries, BodySnoozes int
	BodyDefinite           bool
	BodyKeyed              bool // the body read its key, so its provider can match a repeat; with Abandon, only that it began (BodyCut)
	// BodyUnsure: a plain job's body began in this pass and never read its key.
	// Unless this settle says how it ended, no later try can.
	BodyUnsure bool
	// Unbegun, also with Abandon: the pass ended before it called the body, so
	// what Begin noted of a body is taken back when no earlier pass began one.
	Unbegun  bool
	BodyErr  *SavedError
	Progress []byte
	// Continue ends the generation and starts the next one.
	Continue *Continue
	// Abandon gives the run back and settles nothing: the pass's host stopped
	// it, a write failed, or the codec could not work. The run is due at DueAt,
	// now when it is not later, and no signal makes it due sooner; nobody died,
	// so no call counts as reclaimed. An operator's lease goes back with the
	// run as it was.
	Abandon bool
	// NeedsKey, with Abandon, names what this host lacked to read the run:
	// "codec:<name>", "seal:<key id>" or "hash:<key id>". The run keeps the
	// list until a host settles it.
	NeedsKey []string
}

// Continue is the next generation of a run.
type Continue struct {
	Input    []byte // canonical, through the codec
	Codec    string // its name
	Writer   string
	Instance string // derived from the first instance id, the generation and Input
	// Target and ContinueFrom are the version a new run would get now and
	// what its body declares; the store pins the generation by NextPin.
	Target, ContinueFrom int
}
