package journal

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"time"
)

// Table keeps whole runs for a Store: a map, files, or one row per run. Update
// runs fn under the table's lock (or in its transaction) and saves every run
// fn touched when it returns nil; an error saves nothing.
type Table interface {
	// Update may run fn more than once, as a database that retries a
	// transaction does: only the one that is saved counts. The Store calls it to
	// read too. It returns an error of fn so that errors.Is still finds it.
	Update(ctx context.Context, fn func(tx Tx) error) error
}

// Tx is what one Update may touch. A Store decides everything before its
// first change, so an error from fn never leaves a run half changed; an error
// from Run after a change does, and the table must then drop what it holds.
type Tx interface {
	// Run returns a run for change, nil when there is none.
	Run(id RunID) (*RunState, error)
	// Create adds a run that Run did not find.
	Create(st *RunState) error
}

// Stored is one record with its input. Rev is a number no other version of
// any record of the run has, so a table that keeps records apart can name
// each version once and never rewrite it.
type Stored struct {
	Rev    int64  `json:"rev"`             // this version's number, from 1 (RunState.Rev)
	Record Record `json:"record"`          // without its input
	Input  []byte `json:"input,omitempty"` // the record's input, through the codec
}

// PastState is a Stretch as a Store keeps it: with its inputs, and the
// signals its waits took.
type PastState struct {
	Instance   string      `json:"instance"`           // the generation's instance id
	Generation int         `json:"generation"`         // which generation, from 1
	Attempt    int         `json:"attempt"`            // which attempt, from 1
	Records    []*Stored   `json:"records"`            // what moved out of the current calls and signals, in no order
	Children   []ChildLink `json:"children,omitempty"` // the children its calls started
	// Offerable: a ContinueAsNew ended the stretch, and the signals its waits
	// took are offered again when the run starts again from generation 1.
	Offerable bool `json:"offerable,omitempty"`
	// BodyKey is the key of the body that ran in the stretch, "" when no worker
	// began it.
	BodyKey   string    `json:"bodyKey,omitempty"`
	BodyEnd   BodyEnd   `json:"bodyEnd,omitempty"`   // how that body ended
	BodyKeyed bool      `json:"bodyKeyed,omitempty"` // every try of it that may have acted read the key
	Called    bool      `json:"called,omitempty"`    // it saved a call that runs or waits
	Ended     time.Time `json:"ended,omitzero"`      // when the stretch became history
	// Declines are the counts, above 0, its requests ran under: with them a
	// request is the key its provider saw.
	Declines map[string]int `json:"declines,omitempty"`
	// Delivered are the ids of the deliveries that went with the stretch: a second
	// one with such an id is dropped until the generation is pruned.
	Delivered []string `json:"delivered,omitempty"`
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

// GroupState is what a run keeps about the children of one of its Call or Spawn
// records: how they ended, and which of them stopped as changed. The end of a
// Call's child is no part of it: that comes as a signal.
type GroupState struct {
	Size    int               `json:"size"`              // 0: a Call's slot
	Each    bool              `json:"each,omitempty"`    // ReportEach: each end is sent to the run alone too
	Counts  bool              `json:"counts,omitempty"`  // CountsOnly: Done leaves out the children's results
	Ends    map[int]ChildEnd  `json:"ends,omitempty"`    // by child index, how it ended; empty when Apart is set
	From    map[int]string    `json:"from,omitempty"`    // child index: the delivery id of the end kept in Ends
	Changed map[string]string `json:"changed,omitempty"` // by child run id, why it stopped as changed
	Sealed  bool              `json:"sealed,omitempty"`  // Done was sent: every end is taken
	Unmade  int               `json:"unmade,omitempty"`  // items refused before any run had their key: they have no link
	Apart   string            `json:"apart,omitempty"`   // the address its ends are kept under in a GroupTx; "": here
}

// RunState is everything a Store keeps about one run.
type RunState struct {
	Schema        int               `json:"schema"`                 // the SchemaVersion it was created under: recorded, never compared
	Run           RunID             `json:"run"`                    // the run's id
	Flow          string            `json:"flow"`                   // the name of its flow
	Key           string            `json:"key,omitempty"`          // the run's key, "" when it has none
	Label         string            `json:"label,omitempty"`        // a rehearsal's name: the run id its caller asked for
	Labels        map[string]string `json:"labels,omitempty"`       // the run's labels, fixed when it is created
	Dry           bool              `json:"dry,omitempty"`          // a rehearsal (DryRun), never the same run as a real one
	StartInput    []byte            `json:"startInput"`             // the input the run was created with, through StartCodec: never rewritten
	StartFP       string            `json:"startFP"`                // the fingerprint of the plain start input: another one is ErrKeyConflict
	StartWriter   string            `json:"startWriter,omitempty"`  // the version and Go type that wrote StartInput
	StartCodec    string            `json:"startCodec,omitempty"`   // the name of the codec that wrote StartInput
	InputCodec    string            `json:"inputCodec,omitempty"`   // the name of the codec that wrote Input
	OutputCodec   string            `json:"outputCodec,omitempty"`  // the name of the codec that wrote Output
	OutputWriter  string            `json:"outputWriter,omitempty"` // the version and Go type that wrote Output
	Input         []byte            `json:"input"`                  // the current generation's input, through InputCodec
	Writer        string            `json:"writer,omitempty"`       // the version and Go type that wrote Input
	KeyHash       string            `json:"keyHash"`                // the hash scheme of every key and fingerprint the run makes
	FirstInstance string            `json:"firstInstance"`          // the first generation's instance id
	Instance      string            `json:"instance"`               // the current generation's instance id: every key a call sends begins with it
	Generation    int               `json:"generation"`             // from 1; each ContinueAsNew starts the next
	Attempt       int               `json:"attempt"`                // from 1; each reset starts the next, over all generations
	Attempts      []AttemptEnd      `json:"attempts,omitempty"`     // the attempts that resets ended, oldest first
	LookAgain     time.Time         `json:"lookAgain,omitzero"`     // no prune looks at its old generations before then (PruneOld)
	Pin           int               `json:"pin"`                    // the version whose body runs it; an operator may move it
	Version       int               `json:"version"`                // the version the current generation started on; a move leaves it
	PrevPin       int               `json:"prevPin,omitempty"`      // the pin of the generation before, 0 in the first
	Status        RunStatus         `json:"status"`                 // where the run is
	// Token is what a lease must match to write. It goes up whenever the run is
	// taken, given back, reset or cancelled.
	Token       int64 `json:"token"`
	Operator    bool  `json:"operator,omitempty"`    // the lease is an operator's
	CancelAsked bool  `json:"cancelAsked,omitempty"` // running, and asked to stop: it ends cancelled unless it ends done
	// Wake: a signal, or the end of a child's old attempt, came during the pass,
	// so the run is due again as soon as it parks.
	Wake bool `json:"wake,omitempty"`
	// DueAt is, of a queued run, when its next pass may begin; of a waiting one,
	// when it is due at the latest, zero when only a signal makes it due.
	DueAt     time.Time `json:"dueAt,omitzero"`
	Waits     []Waiting `json:"waits,omitempty"`     // waiting: what the last pass parked on
	ChangedBy RunID     `json:"changedBy,omitempty"` // the child that stopped this run as changed
	ChangedAt time.Time `json:"changedAt,omitzero"`  // since when the run stands changed
	Output    []byte    `json:"output,omitempty"`    // done: the result, through OutputCodec
	// Err is why the run failed or changed. A cancelled one may keep the error of
	// its last pass.
	Err         *SavedError `json:"err,omitempty"`
	Anchor      string      `json:"anchor,omitempty"`     // failed: the key of the call a reset starts from by default, "" for none
	Progress    []byte      `json:"progress,omitempty"`   // the last value the flow published for people, through the codec
	Created     time.Time   `json:"created,omitzero"`     // when the run was created
	Ended       time.Time   `json:"ended,omitzero"`       // when it was done or cancelled
	TimeoutFrom time.Time   `json:"timeoutFrom,omitzero"` // what a whole-run timeout counts from
	bodyState
	Refused bool `json:"refused,omitempty"` // failed: its parent's call asked again and the start was refused, so no body ran
	// BodyErrs are the errors of a plain job's tries that another try followed,
	// snoozes too: the newest MaxTryErrs, the oldest first. They outlive a reset.
	BodyErrs []SavedError `json:"bodyErrs,omitempty"`
	LastPass time.Time    `json:"lastPass,omitzero"` // when its last pass ended, or its worker was found dead: it did nothing since
	// Accepted is an operator's yes to making again what a replaced child did, by
	// that child: a digest of what stood of it then (saveAcceptance).
	Accepted map[RunID]string `json:"accepted,omitempty"`
	// Declines counts how often a key was raised, after a definite no or by
	// NextKey, by the identity of a request, a child or a body. WithDecline puts
	// the count into the next key.
	Declines    map[string]int         `json:"declines,omitempty"`
	KeepDone    bool                   `json:"keepDone,omitempty"`    // the choice of the reset that began the attempt, for the children it starts
	DropSignals bool                   `json:"dropSignals,omitempty"` // as KeepDone
	NeedsKey    []string               `json:"needsKey,omitempty"`    // what hosts lacked to read or match it (Settlement), until a pass settles
	LetGo       bool                   `json:"-"`                     // the generation above that names it was pruned; the backend saves it apart
	Held        bool                   `json:"held,omitempty"`        // given back until DueAt: nothing makes it due sooner
	Seq         int64                  `json:"seq"`                   // the last Record.Seq that was given
	Rev         int64                  `json:"rev"`                   // the last Stored.Rev that was given
	SignalCount map[string]int         `json:"signalCount,omitempty"` // by signal name, how many were kept: it numbers the next
	Delivered   map[string]bool        `json:"delivered,omitempty"`   // the delivery ids of the current generation (delivered.go)
	Groups      map[string]*GroupState `json:"groups,omitempty"`      // by the key of the Call or Spawn record
	Children    []ChildLink            `json:"children,omitempty"`    // the children of the current calls
	Parent      *Parent                `json:"parent,omitempty"`      // the call that started the run, nil when none did
	AskedBy     []RunID                `json:"askedBy,omitempty"`     // running, and these runs' calls wait for this attempt to end
	stub        *stub                  // no run: only the end of a child that is not started
	Calls       map[string]*Stored     `json:"calls,omitempty"`   // the current records, by key
	Signals     []*Stored              `json:"signals,omitempty"` // the kept signals, those that a current call took too
	Past        []*PastState           `json:"past,omitempty"`    // what ended attempts and generations left
	Page        []Record               `json:"page,omitempty"`    // lines the library wrote for people
}

// bodyState is what a run knows of the body of its current attempt and
// generation, for a plain job above all. A fresh start clears all of it.
type bodyState struct {
	BodyTries    int       `json:"bodyTries,omitempty"`    // the tries that ended, without the snoozes
	BodySnoozes  int       `json:"bodySnoozes,omitempty"`  // how often it asked to run later
	BodyReclaims int       `json:"bodyReclaims,omitempty"` // how often a pass of it was found dead
	BodyDefinite bool      `json:"bodyDefinite,omitempty"` // its last try failed with a definite no
	BodyStarted  time.Time `json:"bodyStarted,omitzero"`   // when the first pass that may have begun it took the run; zero: none did
	// BodyNew: the pass that holds the run set BodyStarted, so it can take it
	// back.
	BodyNew bool `json:"bodyNew,omitempty"`
	// BodyKeyed: a pass that settled read the body's key.
	BodyKeyed bool `json:"bodyKeyed,omitempty"`
	// BodyUnsure: a try of a plain job's body that never read its key may have
	// acted, and no later answer settles it.
	BodyUnsure bool `json:"bodyUnsure,omitempty"`
	// BodyCut: a plain job's last try began, or may have, and nobody saved how it
	// ended.
	BodyCut bool `json:"bodyCut,omitempty"`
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
	st.Page = append(st.Page, Record{
		Key:     "~page#" + strconv.Itoa(len(st.Page)),
		Kind:    KindEvent,
		Status:  StatusDone,
		Attempt: st.Attempt,
		Output:  mustJSON(line),
		Seq:     st.Seq,
		Ended:   now,
	})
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
		BodyKey: p.BodyKey, BodyEnd: p.BodyEnd, BodyKeyed: p.BodyKeyed, Called: p.Called, Declines: maps.Clone(p.Declines)}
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
