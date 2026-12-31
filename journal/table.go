package journal

import (
	"context"
	"slices"
	"strconv"
	"time"
)

// Table keeps whole runs for a Store: a map, files, or one row per run. Update
// runs fn under the table's lock (or in its transaction) and saves every run
// fn touched when it returns nil; an error saves nothing.
type Table interface {
	Update(ctx context.Context, fn func(tx Tx) error) error
}

// Tx is what one Update may touch. A Store decides everything before its
// first change, so an error from fn never leaves a run half changed; an error
// from Run after a change does, and the table must then drop what it holds.
type Tx interface {
	// Run returns a run for change, nil when there is none.
	Run(id RunID) (*RunState, error)
	// Create adds a run.
	Create(st *RunState) error
}

// Stored is one record with its input. Rev is a number no other version of
// any record of the run has, so a table that keeps records apart can name
// each version once and never rewrite it.
type Stored struct {
	Rev    int64  `json:"rev"`
	Record Record `json:"record"`
	Input  []byte `json:"input,omitempty"`
}

// PastState is a Stretch as a Store keeps it: with its inputs, and the
// signals its waits took.
type PastState struct {
	Instance   string      `json:"instance"`
	Generation int         `json:"generation"`
	Attempt    int         `json:"attempt"`
	Records    []*Stored   `json:"records"`
	Children   []ChildLink `json:"children,omitempty"`
	// Offerable: a ContinueAsNew ended the stretch, and the signals its waits
	// took are offered again when the run starts again from generation 1.
	Offerable bool `json:"offerable,omitempty"`
	// The body that ran in the stretch: its key, how it ended, whether every
	// try of it that may have acted read the key, and whether it saved a call
	// that runs or waits (trace.go).
	BodyKey   string    `json:"bodyKey,omitempty"`
	BodyEnd   BodyEnd   `json:"bodyEnd,omitempty"`
	BodyKeyed bool      `json:"bodyKeyed,omitempty"`
	Called    bool      `json:"called,omitempty"`
	Ended     time.Time `json:"ended,omitzero"` // when the stretch became history
	// Declines are the counts, above 0, its requests ran under: with them a
	// request is the key its provider saw.
	Declines map[string]int `json:"declines,omitempty"`
	// Pruned is the line a pruned generation leaves in place of its Records
	// and Children, for as long as the run's row exists (PruneOld writes it).
	Pruned *PrunedStretch `json:"pruned,omitempty"`
}

// PrunedStretch is what is still known of a pruned generation.
type PrunedStretch struct {
	Stood    bool `json:"stood,omitempty"`    // an effect, its body's trace or a run below it was done or unknown
	Children int  `json:"children,omitempty"` // how many children it started
	Took     bool `json:"took,omitempty"`     // its waits took signals
	GaveBack bool `json:"gaveBack,omitempty"` // it, or a run below it, held a compensation that is or may be done
}

// GroupState is the place the children of one Call or Spawn record end: a
// Call's slot, or a group's row.
type GroupState struct {
	Size    int               `json:"size"` // 0: a Call's slot
	Each    bool              `json:"each,omitempty"`
	Counts  bool              `json:"counts,omitempty"`
	Ends    map[int]ChildEnd  `json:"ends,omitempty"`
	From    map[int]string    `json:"from,omitempty"`    // child index: the delivery id of the end kept in Ends
	Changed map[string]string `json:"changed,omitempty"` // child run id: its first difference
	Sealed  bool              `json:"sealed,omitempty"`  // Done was sent: every end is taken
	Unmade  int               `json:"unmade,omitempty"`  // items refused before any run had their key: they have no link
	Apart   string            `json:"apart,omitempty"`   // the address its ends are kept under in a GroupTx; "": here
}

// RunState is everything a Store keeps about one run.
type RunState struct {
	Schema        int                    `json:"schema"` // the SchemaVersion it was created under: recorded, never compared
	Run           RunID                  `json:"run"`
	Flow          string                 `json:"flow"`
	Key           string                 `json:"key,omitempty"`
	Label         string                 `json:"label,omitempty"`
	Labels        map[string]string      `json:"labels,omitempty"`
	Dry           bool                   `json:"dry,omitempty"`
	StartInput    []byte                 `json:"startInput"` // the run's identity: never rewritten
	StartFP       string                 `json:"startFP"`
	StartWriter   string                 `json:"startWriter,omitempty"`
	StartCodec    string                 `json:"startCodec,omitempty"`
	InputCodec    string                 `json:"inputCodec,omitempty"`
	OutputCodec   string                 `json:"outputCodec,omitempty"`
	OutputWriter  string                 `json:"outputWriter,omitempty"` // the version and Go type that wrote Output
	Input         []byte                 `json:"input"`                  // the current generation's
	Writer        string                 `json:"writer,omitempty"`
	KeyHash       string                 `json:"keyHash"`
	FirstInstance string                 `json:"firstInstance"`
	Instance      string                 `json:"instance"`
	Generation    int                    `json:"generation"`
	Attempt       int                    `json:"attempt"`
	Attempts      []AttemptEnd           `json:"attempts,omitempty"`
	LookAgain     time.Time              `json:"lookAgain,omitzero"` // an old generation had to stay: not before it does a prune look again (PruneOld)
	Pin           int                    `json:"pin"`
	Version       int                    `json:"version"`
	PrevPin       int                    `json:"prevPin,omitempty"`
	Status        RunStatus              `json:"status"`
	Token         int64                  `json:"token"`
	Operator      bool                   `json:"operator,omitempty"` // the lease is an operator's
	CancelAsked   bool                   `json:"cancelAsked,omitempty"`
	Wake          bool                   `json:"wake,omitempty"` // a signal arrived during the pass
	DueAt         time.Time              `json:"dueAt,omitzero"`
	Waits         []Waiting              `json:"waits,omitempty"`
	ChangedBy     RunID                  `json:"changedBy,omitempty"` // the child that stopped this run as changed
	ChangedAt     time.Time              `json:"changedAt,omitzero"`  // since when the run stands changed
	Output        []byte                 `json:"output,omitempty"`
	Err           *SavedError            `json:"err,omitempty"`
	Anchor        string                 `json:"anchor,omitempty"`
	Progress      []byte                 `json:"progress,omitempty"`
	Created       time.Time              `json:"created,omitzero"`
	Ended         time.Time              `json:"ended,omitzero"`
	TimeoutFrom   time.Time              `json:"timeoutFrom,omitzero"`
	BodyTries     int                    `json:"bodyTries,omitempty"`
	BodySnoozes   int                    `json:"bodySnoozes,omitempty"`
	BodyReclaims  int                    `json:"bodyReclaims,omitempty"`
	BodyDefinite  bool                   `json:"bodyDefinite,omitempty"`
	BodyKeyed     bool                   `json:"bodyKeyed,omitempty"`  // a pass that settled read the body's key
	BodyUnsure    bool                   `json:"bodyUnsure,omitempty"` // a try of a plain job's body that never read its key may have acted: no later answer settles it
	BodyCut       bool                   `json:"bodyCut,omitempty"`    // a plain job's last try began, or may have, and nobody saved how it ended
	Refused       bool                   `json:"refused,omitempty"`    // failed: its parent's call asked again and the start was refused, so no body ran
	BodyStarted   time.Time              `json:"bodyStarted,omitzero"`
	BodyNew       bool                   `json:"bodyNew,omitempty"` // the pass that holds the run set BodyStarted, so it can take it back
	BodyErrs      []SavedError           `json:"bodyErrs,omitempty"`
	LastPass      time.Time              `json:"lastPass,omitzero"`  // when its last pass ended, or its worker was found dead: it did nothing since
	Accepted      map[RunID]string       `json:"accepted,omitempty"` // replaced child: what stood of it when an operator said to make it again (judge.go)
	Declines      map[string]int         `json:"declines,omitempty"`
	KeepDone      bool                   `json:"keepDone,omitempty"`
	DropSignals   bool                   `json:"dropSignals,omitempty"`
	NeedsKey      []string               `json:"needsKey,omitempty"`
	LetGo         bool                   `json:"-"`              // PruneOld took the generation above that names it; the backend keeps it beside the state
	Held          bool                   `json:"held,omitempty"` // given back until DueAt: nothing makes it due sooner
	Seq           int64                  `json:"seq"`
	Rev           int64                  `json:"rev"`
	SignalCount   map[string]int         `json:"signalCount,omitempty"`
	Delivered     map[string]bool        `json:"delivered,omitempty"` // every delivery id, for the run's whole life
	Groups        map[string]*GroupState `json:"groups,omitempty"`    // by the key of the Call or Spawn record
	Children      []ChildLink            `json:"children,omitempty"`
	Parent        *Parent                `json:"parent,omitempty"`
	AskedBy       []RunID                `json:"askedBy,omitempty"` // running, and these runs' calls wait for this attempt to end (childstart.go)
	stub          *stub                  // no run: only the end of a child that is not started (childstart.go)
	Calls         map[string]*Stored     `json:"calls,omitempty"` // the current records, by key
	Signals       []*Stored              `json:"signals,omitempty"`
	Past          []*PastState           `json:"past,omitempty"`
	Page          []Record               `json:"page,omitempty"`
}

// isLeasedBy reports whether lease is the run's current one.
func (st *RunState) isLeasedBy(l Lease) bool {
	return l.Token != "" && strconv.FormatInt(st.Token, 10) == l.Token
}

// stored wraps a record in a new version.
func (st *RunState) stored(r Record, input []byte) *Stored {
	st.Rev++
	r.Input = nil
	return &Stored{Rev: st.Rev, Record: r, Input: input}
}

// isPlainJob reports whether the run's current attempt saved nothing that runs
// or waits: a job, retried and reset as a whole.
func (st *RunState) isPlainJob() bool {
	for _, s := range st.Calls {
		if s.Record.RunsOrWaits() {
			return false
		}
	}
	return true
}

// openCall returns the current Call or Spawn record an address names, nil when a
// reset or a new generation closed it.
func (st *RunState) openCall(a Address) *Record {
	if a.Instance != st.Instance {
		return nil
	}
	if s := st.Calls[a.Key]; s != nil && s.Record.Attempt == a.Attempt {
		return &s.Record
	}
	return nil
}

// takerOf returns the current record that took a signal, nil when none did.
func (st *RunState) takerOf(signal string) *Record {
	for _, s := range st.Calls {
		if s.Record.Took == signal {
			return &s.Record
		}
	}
	return nil
}

// archive moves records and children to the history of the current stretch.
func (st *RunState) archive(recs []*Stored, children []ChildLink) *PastState {
	p := &PastState{Instance: st.Instance, Generation: st.Generation, Attempt: st.Attempt, Records: recs, Children: children}
	if len(recs)+len(children) > 0 {
		st.Past = append(st.Past, p)
	}
	return p
}

// note writes a line on the run's page: an event no pass ever matches.
func (st *RunState) note(now time.Time, msg string) { st.noteLine(now, EventLine{Msg: msg}) }

// noteLine is note for a line that a program reads too.
func (st *RunState) noteLine(now time.Time, line EventLine) {
	st.Seq++
	st.Page = append(st.Page, Record{Key: "~page#" + strconv.Itoa(len(st.Page)), Kind: KindEvent, Status: StatusDone, Attempt: st.Attempt, Output: mustJSON(line), Seq: st.Seq, Ended: now})
}

// declinesOf are the decline counts, above 0, of the requests among recs.
func (st *RunState) declinesOf(recs []*Stored) map[string]int {
	var out map[string]int
	for _, r := range recs {
		if n := st.Declines[r.Record.Request]; r.Record.Request != "" && n > 0 {
			if out == nil {
				out = map[string]int{}
			}
			out[r.Record.Request] = n
		}
	}
	return out
}

// stretch is the history of one attempt's part of a generation as it is read.
func (p *PastState) stretch() Stretch {
	x := Stretch{Instance: p.Instance, Generation: p.Generation, Attempt: p.Attempt, Children: slices.Clone(p.Children), Continued: p.Offerable,
		BodyKey: p.BodyKey, BodyEnd: p.BodyEnd, BodyKeyed: p.BodyKeyed, Called: p.Called, Declines: copyMap(p.Declines)}
	for _, r := range p.Records {
		rec := r.Record
		rec.Input = r.Input
		x.Records = append(x.Records, rec)
	}
	sortBySeq(x.Records)
	if p.Pruned != nil {
		line := *p.Pruned
		x.Pruned = &line
	}
	return x
}
