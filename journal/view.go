package journal

import (
	"slices"
	"time"
)

// View is a whole run as a store shows it to people and tools: the run page,
// an export for the replay gate, undo.
type View struct {
	Run           RunID             `json:"run"`                // the run's id
	Flow          string            `json:"flow"`               // the name of its flow
	Key           string            `json:"key,omitempty"`      // the run's key, "" when it has none
	Label         string            `json:"label,omitempty"`    // a rehearsal's name: the run id its caller asked for
	Labels        map[string]string `json:"labels,omitempty"`   // the run's labels
	Dry           bool              `json:"dry,omitempty"`      // a rehearsal (DryRun), never the same run as a real one
	Status        RunStatus         `json:"status"`             // where the run is
	Pin           int               `json:"pin"`                // the version whose body runs it; an operator may move it
	Version       int               `json:"version"`            // the version the current generation started on
	PrevPin       int               `json:"prevPin,omitempty"`  // the pin of the generation before, 0 in the first
	Instance      string            `json:"instance"`           // the current generation's instance id
	FirstInstance string            `json:"firstInstance"`      // the first generation's instance id
	Generation    int               `json:"generation"`         // from 1; each ContinueAsNew starts the next
	Attempt       int               `json:"attempt"`            // from 1; each reset starts the next, over all generations
	Attempts      []AttemptEnd      `json:"attempts,omitempty"` // the attempts that resets ended, oldest first
	KeyHash       string            `json:"keyHash,omitempty"`  // the hash scheme of every key and fingerprint the run makes
	// Tick is the planned time of the schedule that started the run, zero for
	// any other run. A Store does not know it: engine/history fills it in.
	Tick        time.Time `json:"tick,omitzero"`
	StartInput  []byte    `json:"startInput,omitempty"`  // the input the run was created with, through StartCodec
	StartCodec  string    `json:"startCodec,omitempty"`  // the name of the codec that wrote StartInput
	StartFP     string    `json:"startFP,omitempty"`     // the fingerprint of the plain start input
	Input       []byte    `json:"input,omitempty"`       // the current generation's input, through InputCodec
	InputCodec  string    `json:"inputCodec,omitempty"`  // the name of the codec that wrote Input
	Writer      string    `json:"writer,omitempty"`      // the version and Go type that wrote Input
	Output      []byte    `json:"output,omitempty"`      // done: the result, through OutputCodec
	OutputCodec string    `json:"outputCodec,omitempty"` // the name of the codec that wrote Output
	// Err is why the run failed or changed. A cancelled one may keep the error of
	// its last pass.
	Err *SavedError `json:"err,omitempty"`
	// Anchor is, for a failed run, the key of the failed call that its error wraps, the
	// earliest of several, or of the last call that failed when it wraps none; "" when no
	// call failed. The failed child of a Spawn is not in it: ask ResetPoints where a reset
	// begins.
	Anchor string `json:"anchor,omitempty"`
	// DueAt is, of a queued run, when its next pass may begin; of a waiting one,
	// when it is due at the latest, zero when only a signal makes it due.
	DueAt         time.Time         `json:"dueAt,omitzero"`
	NeedsKey      []string          `json:"needsKey,omitempty"`      // see Settlement
	Waits         []Waiting         `json:"waits,omitempty"`         // waiting: what the last pass parked on
	Progress      []byte            `json:"progress,omitempty"`      // the last value the flow published for people, through ProgressCodec
	ProgressCodec string            `json:"progressCodec,omitempty"` // the name of the codec that wrote Progress
	Created       time.Time         `json:"created,omitzero"`        // when the run was created
	UndoOf        RunID             `json:"undoOf,omitempty"`        // the run it undid an effect of, "" for any other run
	Ended         time.Time         `json:"ended,omitzero"`          // when it was done or cancelled
	LastPass      time.Time         `json:"lastPass,omitzero"`       // when its last pass ended: it began nothing since
	Undone        *UndoMark         `json:"undone,omitempty"`        // an undo of the current attempt began, and what it gives back
	CancelAsked   bool              `json:"cancelAsked,omitempty"`   // running, and asked to stop
	Accepted      map[RunID]string  `json:"accepted,omitempty"`      // what an operator said to make again: see RunState
	TimeoutFrom   time.Time         `json:"timeoutFrom,omitzero"`    // what a whole-run timeout counts from
	BodyTries     int               `json:"bodyTries,omitempty"`     // a plain job: the tries that ended, without the snoozes
	BodyDefinite  bool              `json:"bodyDefinite,omitempty"`  // the body's last try failed with a definite no, which speaks for all its tries under its key
	BodyErrs      []SavedError      `json:"bodyErrs,omitempty"`      // the errors of a plain job's tries that another try followed, the oldest first
	Declines      map[string]int    `json:"declines,omitempty"`      // how often a key was raised, by the identity of a request, a child or a body
	BodyKey       string            `json:"bodyKey,omitempty"`       // the body of the current attempt, as in a Stretch
	BodyEnd       BodyEnd           `json:"bodyEnd,omitempty"`       // how that body ended, or that nobody knows yet
	BodyKeyed     bool              `json:"bodyKeyed,omitempty"`     // every try of it that may have acted read its key
	BodyTwice     bool              `json:"bodyTwice,omitempty"`     // it is done, and an earlier try may have done the work too, as in a Stretch
	Parent        *Parent           `json:"parent,omitempty"`        // the call that started the run, nil when none did
	LetGo         bool              `json:"letGo,omitempty"`         // the generation above that names it was pruned: see RunState
	Children      []ChildLink       `json:"children,omitempty"`      // the children of the current calls
	Records       []Record          `json:"records"`                 // the current attempt's, and the kept signals; a page for people shows the calls and Untaken
	Inputs        map[string][]byte `json:"inputs,omitempty"`        // the current records' inputs, by key, each through the Codec of its record
	Past          []Stretch         `json:"past,omitempty"`          // ended attempts and generations, oldest first
	Page          []Record          `json:"page,omitempty"`          // events the library wrote on the run's page, the newest 1,000 at least

	changedBy RunID // the child that stopped the run as changed, "" when its own code did

	undone map[string]bool               // the calls that a compensation of the run names, as withUndone found them; nil: nobody looked
	ends   map[Address]map[RunID]bool    // what endsTaken found, of each Spawn that was asked about; nil: not kept
	asked  map[childAsked][]startingCall // what callsOf found, once somebody asked; nil: not kept
}

// withUndone looks once which calls a compensation names. Who asks of each call whether it
// was given back asks this first: a run may have thousands.
func (v View) withUndone() View {
	v.undone, v.ends, v.asked = map[string]bool{}, map[Address]map[RunID]bool{}, map[childAsked][]startingCall{}
	for _, s := range v.stretches() {
		for _, r := range s.Records {
			if r.Compensates != "" {
				v.undone[r.Compensates] = true
			}
		}
	}
	return v
}

// isNeverUndone reports whether no compensation names a try of the work.
func (v View) isNeverUndone(work workTries) bool {
	return v.undone != nil && !slices.ContainsFunc(work, func(t tryOf) bool { return v.undone[t.call.Key] })
}

// AttemptEnd is an attempt a reset ended.
type AttemptEnd struct {
	N      int       `json:"n"`                // which attempt, from 1
	From   string    `json:"from"`             // where the reset started: a call's key, FromStart or FromBody
	Status RunStatus `json:"status"`           // the run's status when it was reset
	Ended  time.Time `json:"ended,omitzero"`   // when the reset ended it
	Undone *UndoMark `json:"undone,omitempty"` // an undo of it began
}

// Stretch is what one attempt left behind in one generation: records a reset
// or a ContinueAsNew moved out of the current ones. A pass never reads it. A run has one
// for each attempt in each generation, no more. What comes later, as the end of a child
// that the attempt started, goes into the one it belongs to.
type Stretch struct {
	Instance   string      `json:"instance"`           // the generation's instance id
	Generation int         `json:"generation"`         // which generation, from 1
	Attempt    int         `json:"attempt"`            // which attempt, from 1
	Records    []Record    `json:"records"`            // what moved out of the current calls and signals, in Seq order
	Children   []ChildLink `json:"children,omitempty"` // the children its calls started
	// Continued: a ContinueAsNew ended it, and the run has not started again from its
	// first generation since. Only a child does that, when a reset of its parent makes
	// it again: a reset of the run itself stays in its generation.
	Continued bool `json:"continued,omitempty"`
	// BodyKey is the key of the body that ran in it, "" when no worker began it.
	BodyKey string  `json:"bodyKey,omitempty"`
	BodyEnd BodyEnd `json:"bodyEnd,omitempty"` // how that body ended
	// BodyKeyed: each try of the body that may have acted read the key, so a
	// later no under it settles them.
	BodyKeyed bool `json:"bodyKeyed,omitempty"`
	// BodyTwice: the body is done, and an earlier try of it that got no answer may
	// have done the work too, since no key ties the two.
	BodyTwice bool `json:"bodyTwice,omitempty"`
	// Called: the body saved a call that runs or waits. One that saved none did
	// its work, if any, in no record (Trace).
	Called bool `json:"called,omitempty"`
	// Declines are the counts, above 0, that its requests and those of the older attempts of
	// its generation had in it. Older code kept those of its own requests alone, so a count
	// that is missing for another request may be one that nobody knows.
	Declines map[string]int `json:"declines,omitempty"`
	// Pruned is all that is left of a generation whose Records and Children
	// were pruned: a reader that must see its effects refuses, and never takes
	// the empty lists for "it did nothing".
	Pruned *PrunedStretch `json:"pruned,omitempty"`
}

// ChildLink is a child run a Call or Spawn record started.
type ChildLink struct {
	Run      RunID  `json:"run"`                // the child
	Record   string `json:"record"`             // the key of the Call or Spawn
	Identity string `json:"identity"`           // the child's key without a decline suffix
	Detached bool   `json:"detached,omitempty"` // a cancel or the end of the parent leaves it alone
	// WentOn: the child was reset or resumed alone after this run could take its end, so what
	// the call heard of it, if anything, may not hold any more. Ask the child, or undo.Plan.
	WentOn bool `json:"wentOn,omitempty"`
}

// calls are the calls of the current attempt, without the kept signals.
func (v View) calls() []Record {
	var out []Record
	for _, r := range v.stretches()[0].Records {
		if r.Kind != KindSignal {
			out = append(out, r)
		}
	}
	return out
}

// Untaken returns the kept signals no current record has taken. A signal in Records
// whose ID begins with "~" is the library's own, such as the end of a child, and so is
// a wait whose Action does. Leave them out of a page for people. A flow that waits only
// for Group.Ended never takes the one that says that the whole group ended.
func (v View) Untaken() []Record {
	took := map[string]bool{}
	for _, r := range v.Records {
		if r.Took != "" {
			took[r.Took] = true
		}
	}
	var out []Record
	for _, r := range v.Records {
		if r.Kind == KindSignal && !took[r.Key] {
			out = append(out, r)
		}
	}
	return out
}
