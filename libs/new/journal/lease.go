package journal

import (
	"context"
	"fmt"
	"slices"
	"time"
)

// RunLock is the lease step of a store RunInline runs on: taking a run and
// ending a pass, under the store's own lock.
type RunLock interface {
	// Begin takes a run for one pass (or for an operator's change), creating
	// it when it does not exist. It refuses another start input with
	// ErrKeyConflict, another flow or dry mark with ErrMisuse and a body of a
	// version the run is not pinned to with ErrPinned, and never moves the
	// pin. A run that stopped comes back with its status and no lease, unless
	// the request resumes it; so does a job whose next try is not due yet
	// (queued, with its DueAt).
	Begin(ctx context.Context, req BeginRequest) (Begun, error)

	// Settle ends what Begin began and gives the run back. A stale lease
	// changes nothing (ErrLeaseLost). A status no pass can end with is
	// ErrMisuse; an operator's lease takes only a cancel, or Abandon.
	Settle(ctx context.Context, lease Lease, s Settlement) ([]Change, error)
}

// BeginRequest is one Begin. Fields may be added.
type BeginRequest struct {
	Run         RunID             // the run to take, or to create
	Flow        string            // the name of its flow
	Key         string            // the run's key; "" when it has none
	Version     int               // the body's version; a new run is pinned to it
	UpgradeFrom int               // the oldest pin the body may run too; 0: only its own Version
	Input       []byte            // the canonical start input, through the codec
	InputFP     string            // its fingerprint: what "the same input" means
	Codec       string            // the name of the codec that wrote Input
	Writer      string            // who built Input
	KeyHash     string            // the hash scheme of every key of a new run
	Dry         bool              // a rehearsal: a run is one or it is not, for good
	Label       string            // a rehearsal's name
	Labels      map[string]string // of a new run
	Now         time.Time         // the host's clock
	// UndoOf says that a new run is the undo of an effect of that run. A prune
	// keeps it as long as that run is there, for nothing else knows of the undo.
	UndoOf RunID
	// Resume continues a failed or changed run as it stands. A plain job has
	// nothing to continue over and is refused with ErrMisuse.
	Resume bool
	// Overdue takes a plain job between tries although its next one is not
	// due: a Timeout passed, and only a pass can end the run for it.
	Overdue bool
	// Operator takes a lease for a change, not for a pass: a Reset, or a
	// Settle that cancels the run. A run that does not exist is ErrNotFound.
	Operator bool
	// Undone, with Operator, adds this mark to the run's and takes no lease: an undo of the
	// run begins. A run that has not stopped is refused with ErrLeaseLost.
	Undone *UndoMark
	// Inline marks a pass of RunInline. While one such pass of this process
	// holds a run, another is refused with ErrLeaseLost: the second would run
	// the calls of the first beside it.
	Inline bool
	// Parent is set for a child run: the call that starts it. For a call made
	// again this is how the child starts again: its next attempt, from its
	// start, in the place this call gives it and on Version.
	Parent *Parent
	// KeepDone and DropSignals are the choices of the reset that began the
	// parent's attempt, used when the child is started again.
	KeepDone, DropSignals bool

	// The fields below count only with Parent. The host states the facts, and
	// the store decides what they come to: a fact that does not matter for this
	// start is passed over.

	// ParentLease is the lease of the parent's pass that makes the start. When
	// it is no longer the parent's, nothing starts (ErrLeaseLost).
	ParentLease Lease
	// LeaseOver: if the child is running, its lease has run out. Its worker
	// counts as dead, so the child may start again; else it is asked to stop.
	LeaseOver bool
	// Refused is why this child may not start: the parent's call gets a failed
	// end with it.
	Refused *SavedError
	// Pruned is set when the child's run was pruned and only its key is left. It
	// cannot start again: the parent's call gets a failed end.
	Pruned *PrunedChild
	// Unfit is why the input does not pass the check of the child's flow. A
	// start that would run the body is refused with ErrDecode.
	Unfit *SavedError
	// PinNow finds the version when Version is 0, in the same write. It is
	// called only when a body is to run.
	PinNow func() (version int, err error)
}

// Parent is the call that started a run.
type Parent struct {
	Run      RunID  `json:"run"`                // the parent
	Address  string `json:"address"`            // of the parent's call, as Address.String writes it
	Identity string `json:"identity"`           // the child's identity, its key without a decline suffix
	Index    int    `json:"index"`              // the child's place in the Spawn's list; 0 for a Call
	Size     int    `json:"size"`               // the group's size; 0 for a Call
	Each     bool   `json:"each,omitempty"`     // ReportEach: the parent gets each child's end as it comes, too
	Counts   bool   `json:"counts,omitempty"`   // CountsOnly: the Done has no outputs
	Detached bool   `json:"detached,omitempty"` // the child goes on when the parent ends or is cancelled
	// Undoing: the call that started the child compensates an effect, or the
	// parent is itself such a run. Creating the child sets it.
	Undoing bool `json:"undoing,omitempty"`
}

// isUndoing reports whether the run is part of a compensation; one that no call
// started is not. Of a run ask GivesBack: an undo run has no call above it.
func (p *Parent) isUndoing() bool { return p != nil && p.Undoing }

// GivesBack reports whether all that the run does gives something back: a call that
// compensates an effect led to it, or it is an undo run. A pass of it gets Begun.GivesBack.
func (v View) GivesBack() bool { return v.UndoOf != "" || v.Parent.isUndoing() }

// givesBack is View.GivesBack.
func (st *RunState) givesBack() bool { return st.UndoOf != "" || st.Parent.isUndoing() }

// Answers reports whether the child was started by the call at this address: a
// parent's later attempt starts the child again under another one.
func (p *Parent) Answers(call Address) bool { return p != nil && p.Address == call.String() }

// isIn reports whether the call that started the child was made in a run with these
// instances. A run id may be used again once its run is gone, and an instance never is. An
// address that cannot be read says nothing against it.
func (p *Parent) isIn(instances []string) bool {
	at, ok := ParseAddress(p.Address)
	return !ok || slices.Contains(instances, at.Instance)
}

// instanceOf is the instance of a generation, which a line that a prune left keeps apart.
func instanceOf(instance string, line *PrunedStretch) string {
	if line != nil {
		return line.Instance
	}
	return instance
}

// Above reads the run whose call started this one. It is ErrNotFound when that run is gone,
// also when a later run has its id by now: what that one did says nothing of this run. A
// run that no call started is ErrMisuse.
func (v View) Above(read ReadRun) (View, error) {
	if v.Parent == nil || read == nil {
		return View{}, fmt.Errorf("%w: no call started run %s, or there is no way to read the run above it", ErrMisuse, v.Run)
	}
	up, err := read(v.Parent.Run)
	if err != nil {
		return View{}, err
	}
	instances := make([]string, 0, 1+len(up.Past))
	for _, s := range up.stretches() {
		instances = append(instances, instanceOf(s.Instance, s.Pruned))
	}
	if !v.Parent.isIn(instances) {
		return View{}, fmt.Errorf("%w: run %s, which called %s: another run has its id now", ErrNotFound, up.Run, v.Run)
	}
	return up, nil
}

// Begun is what a pass is told about its run.
type Begun struct {
	Stopping      bool              // Store.Create: work of the child's old attempt still runs; the parent asks again when it ended
	Unstarted     bool              // no run was started: the parent's call has a failed end (Refused, Pruned)
	Changes       []Change          // the status changes the write committed, but for the run it leased or created
	Lease         Lease             // empty when the run had stopped, or is not due
	Status        RunStatus         // of the run after the write
	DueAt         time.Time         // queued: when the next try is due
	Count         int               // records and kept signals; 0: the pass never reads the journal
	Declines      map[string]int    // by identity, how often it was declined (WithDecline)
	Instance      string            // the current generation's id, the base of its keys
	FirstInstance string            // the first generation's, which later ones are derived from
	Generation    int               // from 1; each ContinueAsNew starts the next
	Attempt       int               // from 1; each reset starts the next
	Pin           int               // the version whose body may run it (Takes)
	Version       int               // the version the current generation started on
	PrevPin       int               // the pin of the generation before; 0 in the first
	KeyHash       string            // the hash scheme of its keys: "sha256" or "hmac-sha256/<key id>"
	Input         []byte            // the current generation's
	Codec         string            // Input's
	Writer        string            // who built Input, named when it does not decode
	Dry           bool              // a rehearsal
	Labels        map[string]string // given at its start
	Tick          time.Time         // the schedule tick it was started for; the engine sets it, no Store does
	BodyTries     int               // tries of a plain job's body that ended, snoozes not among them
	BodySnoozes   int               // how often that body snoozed
	BodyReclaims  int               // how often a worker died or lost the run while it held the job
	SlowWrites    int               // the passes since the last that settled which a write too big for its time ended (Settlement.TooSlow)
	BodyStarted   time.Time         // when the first pass of this attempt and generation began: Until counts from it
	BodyErr       *SavedError       // how the job's last try that ended ended, a snooze too; nil: none did
	BodyCut       bool              // a try of the job's body began after that one, and nobody saved how it ended
	TimeoutFrom   time.Time         // what a whole-run timeout counts from
	Key           string            // the run's own key, fixed for its whole life
	KeepDone      bool              // of the reset that began this attempt, for its children (ResetRequest)
	DropSignals   bool              // as KeepDone
	Output        []byte            // when done
	OutputCodec   string            // the name of the codec that wrote Output
	Err           *SavedError       // why the run failed or stopped as changed; a cancelled one may have it too
	GivesBack     bool              // the whole run gives back what a run above it did: an undo, or a child below a compensation
	Owed          []OwedCall        // what earlier attempts gave back, which this one makes again first
	// Stood are the Do, Run and Call calls that an earlier attempt of the generation made
	// and that stand, or may, the newest first. One that is Keyed is here only while it has
	// the key it was sent under, and a Call not when its child told that nothing of it is
	// left. A no that this attempt gets is no news of what was done. A generation with the same
	// number that began with another input (ContinueAsNew) is another one, and is not here.
	Stood []StoodCall
	// StoodPruned: an earlier attempt of the generation did something that stands, or may,
	// and was pruned, so nobody can say which calls that were. It may be any that this
	// attempt makes, so no no that it gets says that nothing was done.
	StoodPruned bool
}

// StoodCall is a call that an earlier attempt made, and that stands or may.
type StoodCall struct {
	Key     string // the place of the call in that attempt
	Request string // Record.Request; "" for a Run, whose place is all that names it
	Action  string // of a Do: the action that sent it. A no of another one settles nothing of it
	Done    bool   // it was done; false: nobody knows
	NoKey   bool   // it was sent with no key, so no answer under a key settles it
	Doubt   Doubt  // why it may be given back already, NoDoubt when nothing says so
}

// Settlement ends a pass, or an operator's lease.
type Settlement struct {
	Run    RunID       // the run the lease is of
	Status RunStatus   // done, failed, changed, cancelled, waiting, or queued (a job's next try)
	Output []byte      // done: the result, through the codec
	Codec  string      // the name of the codec that wrote Output
	Writer string      // the version and Go type that wrote Output
	Err    *SavedError // failed, changed, cancelled: why
	Now    time.Time   // the host's clock; zero: the store's own
	DueAt  time.Time   // waiting, queued: when the run is due (zero: on a signal only)
	Waits  []Waiting   // waiting: what the pass parked on
	Anchor string      // failed: the call a reset starts from by default
	// How often the body of a plain job was tried and how often it snoozed, this
	// pass included.
	BodyTries, BodySnoozes int
	// BodyDefinite: its last try failed with a definite no. When that try did not
	// read the key and an earlier one that did has no answer, the store saves it as
	// unknown: the no says nothing of what was sent under the key.
	BodyDefinite bool
	BodyKeyed    bool // the body read its key, so its provider can match a repeat; with Abandon it also says that the body began (BodyCut)
	// BodyUnsure: a plain job's body began in this pass and never read its key.
	// Unless this settle says how it ended, no later try can.
	BodyUnsure bool
	// Unbegun, also with Abandon: the pass ended before it called the body, so
	// what Begin noted of a body is taken back when no earlier pass began one.
	Unbegun  bool
	BodyErr  *SavedError // queued for a next try: why this one failed, or that it snoozed
	Progress []byte      // the last value the body published, through the codec; nil: the one before stays
	// ProgressCodec is the name of the codec that wrote Progress.
	ProgressCodec string
	// Continue ends the generation and starts the next one.
	Continue *Continue
	// Abandon gives the run back and settles nothing: the pass's host stopped
	// it, a write failed, or the codec could not work. The run is due at DueAt,
	// now when it is not later, and no signal makes it due sooner; nobody died,
	// so no call counts as reclaimed. An operator's lease goes back with the
	// run as it was.
	Abandon bool
	// TooSlow, with Abandon: a write of the pass was too big for the time it had,
	// and will be again. It is counted for the next pass (Begun.SlowWrites).
	TooSlow bool
	// NeedsKey, with Abandon, names what this host lacked to read the run:
	// "codec:<name>", "seal:<key id>" or "hash:<key id>". The run keeps the
	// list until a host settles it.
	NeedsKey []string
}

// Continue is the next generation of a run.
type Continue struct {
	Input    []byte // canonical, through the codec
	Codec    string // its name
	Writer   string // who built Input
	Instance string // derived from the first instance id, the generation and Input
	// Target and ContinueFrom are the version a new run would get now and the
	// oldest pin its body goes on from (0: none). The host fills them, not the
	// pass, and the store pins the generation by NextPin.
	Target, ContinueFrom int
}

// OperatorLease is how long an operator holds a run, by the clock of the store, unless
// the change it was taken for ends the lease sooner.
const OperatorLease = 5 * time.Minute
