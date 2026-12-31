package journal

import "time"

// View is a whole run as a store shows it to people and tools: the run page,
// an export for the replay gate, undo.
type View struct {
	Run           RunID             `json:"run"`
	Flow          string            `json:"flow"`
	Key           string            `json:"key,omitempty"`
	Label         string            `json:"label,omitempty"`
	Labels        map[string]string `json:"labels,omitempty"`
	Dry           bool              `json:"dry,omitempty"`
	Status        RunStatus         `json:"status"`
	Pin           int               `json:"pin"`
	Version       int               `json:"version"` // the version the current generation started on
	PrevPin       int               `json:"prevPin,omitempty"`
	Instance      string            `json:"instance"`
	FirstInstance string            `json:"firstInstance"`
	Generation    int               `json:"generation"`
	Attempt       int               `json:"attempt"`
	Attempts      []AttemptEnd      `json:"attempts,omitempty"`
	KeyHash       string            `json:"keyHash,omitempty"`
	Tick          time.Time         `json:"tick,omitzero"`
	StartInput    []byte            `json:"startInput,omitempty"`
	StartFP       string            `json:"startFP,omitempty"` // its fingerprint
	Input         []byte            `json:"input,omitempty"`   // the current generation's
	InputCodec    string            `json:"inputCodec,omitempty"`
	Writer        string            `json:"writer,omitempty"`
	Output        []byte            `json:"output,omitempty"`
	OutputCodec   string            `json:"outputCodec,omitempty"`
	Err           *SavedError       `json:"err,omitempty"`
	Anchor        string            `json:"anchor,omitempty"`
	DueAt         time.Time         `json:"dueAt,omitzero"`
	NeedsKey      []string          `json:"needsKey,omitempty"` // see Settlement
	Waits         []Waiting         `json:"waits,omitempty"`
	Progress      []byte            `json:"progress,omitempty"`
	Created       time.Time         `json:"created,omitzero"`
	Ended         time.Time         `json:"ended,omitzero"`
	LastPass      time.Time         `json:"lastPass,omitzero"` // when its last pass ended: it did nothing since
	CancelAsked   bool              `json:"cancelAsked,omitempty"`
	Accepted      map[RunID]string  `json:"accepted,omitempty"`   // see RunState
	TimeoutFrom   time.Time         `json:"timeoutFrom,omitzero"` // what a whole-run timeout counts from
	BodyTries     int               `json:"bodyTries,omitempty"`
	BodyDefinite  bool              `json:"bodyDefinite,omitempty"` // the body's last try failed with a definite no
	BodyErrs      []SavedError      `json:"bodyErrs,omitempty"`
	Declines      map[string]int    `json:"declines,omitempty"`
	BodyKey       string            `json:"bodyKey,omitempty"` // the body of the current attempt, as in a Stretch
	BodyEnd       BodyEnd           `json:"bodyEnd,omitempty"`
	BodyKeyed     bool              `json:"bodyKeyed,omitempty"`
	Parent        *Parent           `json:"parent,omitempty"`
	LetGo         bool              `json:"letGo,omitempty"` // the generation above that names it was pruned: see RunState
	Children      []ChildLink       `json:"children,omitempty"`
	Records       []Record          `json:"records"`          // the current attempt's, and the kept signals
	Inputs        map[string][]byte `json:"inputs,omitempty"` // the current records' inputs, by key
	Past          []Stretch         `json:"past,omitempty"`   // ended attempts and generations, oldest first
	Page          []Record          `json:"page,omitempty"`   // events the library wrote on the run's page
}

// AttemptEnd is an attempt a reset ended.
type AttemptEnd struct {
	N      int       `json:"n"`
	From   string    `json:"from"`
	Status RunStatus `json:"status"` // the run's status when it was reset
	Ended  time.Time `json:"ended,omitzero"`
}

// Stretch is what one attempt left behind in one generation: records a reset
// or a ContinueAsNew moved out of the current ones. A pass never reads it.
type Stretch struct {
	Instance   string      `json:"instance"`
	Generation int         `json:"generation"`
	Attempt    int         `json:"attempt"`
	Records    []Record    `json:"records"`
	Children   []ChildLink `json:"children,omitempty"`
	// Continued: a ContinueAsNew ended it, and the run has not started again
	// from its first generation since.
	Continued bool `json:"continued,omitempty"`
	// The body that ran in it: its key ("" when no worker began it), how it
	// ended, whether each try of it that may have acted read the key, so that a
	// later no under it settles them, and whether it saved a call that runs or
	// waits. A body that saved none did its work, if any, in no record (Trace).
	BodyKey   string  `json:"bodyKey,omitempty"`
	BodyEnd   BodyEnd `json:"bodyEnd,omitempty"`
	BodyKeyed bool    `json:"bodyKeyed,omitempty"`
	Called    bool    `json:"called,omitempty"`
	// Declines are the counts, above 0, its requests ran under.
	Declines map[string]int `json:"declines,omitempty"`
	// Pruned is all that is left of a generation whose Records and Children
	// were pruned: a reader that must see its effects refuses, and never takes
	// the empty lists for "it did nothing".
	Pruned *PrunedStretch `json:"pruned,omitempty"`
}

// ChildLink is a child run a Call or Spawn record started.
type ChildLink struct {
	Run      RunID  `json:"run"`
	Record   string `json:"record"`   // the key of the Call or Spawn
	Identity string `json:"identity"` // the child's identity
	Detached bool   `json:"detached,omitempty"`
}

// calls are the calls of the current attempt, without the kept signals.
func (v View) calls() []Record {
	var out []Record
	for _, r := range v.Records {
		if r.Kind != KindSignal {
			out = append(out, r)
		}
	}
	return out
}

// Untaken returns the kept signals no current record has taken.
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
