package journal

import "time"

// RunState is everything a Store keeps about one run. Its fields are in groups by
// what sets them anew, so that the type says what a reset clears: StateAttempt,
// StateOutcome and StateBody as a whole, StateStanding but for the token, and of
// StateRecords the calls from the one it starts at.
//
// It is saved as one JSON object, in which the groups do not show.
type RunState struct {
	StateIdentity
	StateGeneration
	StateAttempt
	StateStanding
	StateOutcome
	StateBody
	StateRecords
	StateFamily
	StateHistory

	LetGo bool  `json:"-"` // the generation above that names it was pruned; the backend saves it apart
	stub  *stub // no run: only the end of a child that is not started
}

// StateIdentity is what a run is created with. Nothing changes it.
type StateIdentity struct {
	Schema        SavedFormat       `json:"schema"`                // the format of all that is saved of the run
	Run           RunID             `json:"run"`                   // the run's id
	Flow          string            `json:"flow"`                  // the name of its flow
	Key           string            `json:"key,omitempty"`         // the run's key, "" when it has none
	Label         string            `json:"label,omitempty"`       // a rehearsal's name: the run id its caller asked for
	Labels        map[string]string `json:"labels,omitempty"`      // the run's labels
	Dry           bool              `json:"dry,omitempty"`         // a rehearsal (DryRun), never the same run as a real one
	StartInput    []byte            `json:"startInput"`            // the input the run was created with, through StartCodec
	StartFP       string            `json:"startFP"`               // the fingerprint of the plain start input: another one is ErrKeyConflict
	StartWriter   string            `json:"startWriter,omitempty"` // the version and Go type that wrote StartInput
	StartCodec    string            `json:"startCodec,omitempty"`  // the name of the codec that wrote StartInput
	KeyHash       string            `json:"keyHash"`               // the hash scheme of every key and fingerprint the run makes
	FirstInstance string            `json:"firstInstance"`         // the first generation's instance id
	Created       time.Time         `json:"created,omitzero"`      // when the run was created
	UndoOf        RunID             `json:"undoOf,omitempty"`      // the run it undid an effect of, "" for any other run (BeginRequest.UndoOf)
}

// StateGeneration is the current generation. A ContinueAsNew replaces it, and a
// child that starts again gets its first one back. A reset of the run alone leaves
// it, and an operator may move Pin.
type StateGeneration struct {
	Instance   string `json:"instance"`             // its instance id: every key a call sends begins with it
	Generation int    `json:"generation"`           // from 1
	Input      []byte `json:"input"`                // its input, through InputCodec
	InputCodec string `json:"inputCodec,omitempty"` // the name of the codec that wrote Input
	Writer     string `json:"writer,omitempty"`     // the version and Go type that wrote Input
	Pin        int    `json:"pin"`                  // the version whose body runs it
	Version    int    `json:"version"`              // the version it started on; a move leaves it
	PrevPin    int    `json:"prevPin,omitempty"`    // the pin of the generation before, 0 in the first
}

// StateAttempt is the current attempt. Each reset, and each start again of a
// child, begins the next one.
type StateAttempt struct {
	Attempt     int       `json:"attempt"`               // from 1, over all generations
	KeepDone    bool      `json:"keepDone,omitempty"`    // the choice of the reset that began it, for the children it starts
	DropSignals bool      `json:"dropSignals,omitempty"` // as KeepDone
	TimeoutFrom time.Time `json:"timeoutFrom,omitzero"`  // what a whole-run timeout counts from; a resume moves it too
	Undone      *UndoMark `json:"undone,omitempty"`      // an undo of the attempt began
}

// StateStanding is where the run stands and who holds it. Only the methods
// of RunState change the status, each with all that belongs to it.
type StateStanding struct {
	Status RunStatus `json:"status"` // where the run is
	// Token is what a lease must match to write. It goes up whenever the run is
	// taken, given back, reset or cancelled.
	Token       int64 `json:"token"`
	Operator    bool  `json:"operator,omitempty"`    // the lease is an operator's
	CancelAsked bool  `json:"cancelAsked,omitempty"` // running, and asked to stop: it ends cancelled unless it ends done
	// Wake: a signal, or the end of a child's old attempt, came during the pass,
	// so the run is due again as soon as it parks.
	Wake bool `json:"wake,omitempty"`
	Held bool `json:"held,omitempty"` // given back until DueAt: nothing makes it due sooner
	// DueAt is, of a queued run, when its next pass may begin; of a waiting one,
	// when it is due at the latest, zero when only a signal makes it due.
	DueAt     time.Time `json:"dueAt,omitzero"`
	Waits     []Waiting `json:"waits,omitempty"`     // waiting: what the last pass parked on
	ChangedBy RunID     `json:"changedBy,omitempty"` // the child that stopped this run as changed
	ChangedAt time.Time `json:"changedAt,omitzero"`  // since when the run stands changed
	// Err is why the run failed or changed. A cancelled one may keep the error of
	// its last pass.
	Err    *SavedError `json:"err,omitempty"`
	Anchor string      `json:"anchor,omitempty"` // failed: the key of the call a reset starts from by default, "" for none
}

// StateOutcome is what the attempt came to. A reset, a ContinueAsNew and a start
// again clear all of it.
type StateOutcome struct {
	Output   []byte    `json:"output,omitempty"`   // done: the result, through OutputCodec
	Ended    time.Time `json:"ended,omitzero"`     // when it was done or cancelled
	Refused  bool      `json:"refused,omitempty"`  // failed: its parent's call asked again and the start was refused, so no body ran
	NeedsKey []string  `json:"needsKey,omitempty"` // what hosts lacked to read or match it (Settlement), until a pass settles
}

// StateBody is what a run knows of the body of its current attempt and
// generation, for a plain job above all. A reset, a ContinueAsNew and a start
// again clear all of it.
type StateBody struct {
	BodyTries    int `json:"bodyTries,omitempty"`    // the tries that ended, without the snoozes
	BodySnoozes  int `json:"bodySnoozes,omitempty"`  // how often it asked to run later
	BodyReclaims int `json:"bodyReclaims,omitempty"` // how often a pass of it was found dead
	// SlowWrites counts the passes that ended because a write was too big for its
	// time (Settlement.TooSlow). A pass that settles clears it.
	SlowWrites   int       `json:"slowWrites,omitempty"`
	BodyDefinite bool      `json:"bodyDefinite,omitempty"` // its last try failed with a definite no, and left no older one under its key open
	BodyStarted  time.Time `json:"bodyStarted,omitzero"`   // when the first pass that may have begun it took the run; zero: none did
	// BodyNew: the pass that holds the run set BodyStarted, so it can take it
	// back.
	BodyNew bool `json:"bodyNew,omitempty"`
	// BodyKeyed: a pass that settled, or that gave the run back, read the body's key.
	BodyKeyed bool `json:"bodyKeyed,omitempty"`
	// BodyUnsure: a try of a plain job's body that never read its key may have
	// acted, and no later answer settles it.
	BodyUnsure bool `json:"bodyUnsure,omitempty"`
	// BodyTwice: a plain job's body is done, and an earlier try of it that got no
	// answer may have done the work too, since no key ties the two.
	BodyTwice bool `json:"bodyTwice,omitempty"`
	// BodyCut: a plain job's last try began, or may have, and nobody saved how it
	// ended.
	BodyCut bool `json:"bodyCut,omitempty"`
}

// StateRecords are the records that a pass reads. A reset moves the calls from
// the one it starts at to the history, and a ContinueAsNew all of them, with the
// signals they took. The counters only go up.
type StateRecords struct {
	Calls       map[string]*Stored `json:"calls,omitempty"`       // the current records, by key
	Signals     []*Stored          `json:"signals,omitempty"`     // the kept signals, those that a current call took too
	SignalCount map[string]int     `json:"signalCount,omitempty"` // by signal name, how many were kept: it numbers the next
	Delivered   map[string]bool    `json:"delivered,omitempty"`   // the delivery ids of the current generation; those of older ones are in Past
	Seq         int64              `json:"seq"`                   // the last Record.Seq that was given
	Rev         int64              `json:"rev"`                   // the last Stored.Rev that was given
}

// StateFamily is the run's place among the runs that calls start.
type StateFamily struct {
	Parent   *Parent                `json:"parent,omitempty"`   // the call that started the run, nil when none did
	Children []ChildLink            `json:"children,omitempty"` // the children of the current calls: they go to the history with their call
	Groups   map[string]*GroupState `json:"groups,omitempty"`   // by the key of the Call or Spawn record, as long as that is current
	AskedBy  []RunID                `json:"askedBy,omitempty"`  // running, and these runs' calls wait for this attempt to end
}

// StateHistory is what outlives resets and generations.
type StateHistory struct {
	Attempts  []AttemptEnd `json:"attempts,omitempty"` // the attempts that resets ended, oldest first
	Past      []*PastState `json:"past,omitempty"`     // what ended attempts and generations left
	LookAgain time.Time    `json:"lookAgain,omitzero"` // no prune looks at its old generations before then (PruneOld)
	Page      []Record     `json:"page,omitempty"`     // lines the library wrote for people, the newest 1,000 at least
	// Declines counts how often a key was raised, after a definite no or by
	// NextKey, by the identity of a request, a child or a body. WithDecline puts
	// the count into the next key.
	Declines map[string]int `json:"declines,omitempty"`
	// Accepted is an operator's yes to making again what a replaced child did, by
	// that child: a digest of what stood of it then.
	Accepted map[RunID]string `json:"accepted,omitempty"`
	// BodyErrs are the errors of a plain job's tries that another try followed,
	// snoozes too: the newest MaxTryErrs, the oldest first.
	BodyErrs      []SavedError `json:"bodyErrs,omitempty"`
	Progress      []byte       `json:"progress,omitempty"`      // the last value the flow published for people, through ProgressCodec
	ProgressCodec string       `json:"progressCodec,omitempty"` // the name of the codec that wrote Progress
	LastPass      time.Time    `json:"lastPass,omitzero"`       // when its last pass ended, or its worker was found dead: it began nothing since
	OutputCodec   string       `json:"outputCodec,omitempty"`   // the name of the codec that wrote the last Output, also once a reset cleared that
	OutputWriter  string       `json:"outputWriter,omitempty"`  // the version and Go type that wrote it
}
