package journal

import (
	"context"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Table keeps whole runs for a Store: a map, files, or one row per run. Update
// runs fn under the table's lock (or in its transaction) and saves every run
// fn touched when it returns nil; an error saves nothing. Once Update returned nil the
// runs are safe, as far as the Store promises: what is lost after that, as in a power
// cut, is done a second time.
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
// signals its waits took. A run has one for each attempt in each generation, no more,
// the oldest first.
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
	BodyKey   string  `json:"bodyKey,omitempty"`
	BodyEnd   BodyEnd `json:"bodyEnd,omitempty"`   // how that body ended
	BodyKeyed bool    `json:"bodyKeyed,omitempty"` // every try of it that may have acted read the key
	// BodyTwice: it is done, and an earlier try of it may have done the work too.
	BodyTwice bool      `json:"bodyTwice,omitempty"`
	Called    bool      `json:"called,omitempty"` // it saved a call that runs or waits
	Ended     time.Time `json:"ended,omitzero"`   // when the stretch became history
	// Declines are the counts, above 0, that its requests and those of the older attempts
	// of its generation had in it: with them a request is the key its provider saw, or would
	// have seen. Older code kept those of its own requests alone.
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
	// NothingLeft: when it was pruned, all that it or a run below it did was given
	// back, or was done again by a later attempt, which speaks for it.
	// Without it, with Stood, something of it stands or may.
	NothingLeft bool `json:"nothingLeft,omitempty"`
	// Doubt: a compensation of the run, by a call above, would not have been sure to speak
	// for all of it, since it could not give something back itself, say, or may have done
	// something twice.
	Doubt bool `json:"doubt,omitempty"`
	// SureIfDone: such a compensation speaks for all of it also when the run ends done,
	// whose caller hears a result and nothing of a call with an unknown end. A line without
	// it, as older code wrote, leaves that open.
	SureIfDone bool `json:"sureIfDone,omitempty"`
	// Instance is the generation's instance id: a run that starts again comes to a second
	// generation of the same number, whose calls have other keys. A line without it, as older
	// code wrote, may be of either.
	Instance string `json:"instance,omitempty"`
}

// mayStand reports whether something of what the line speaks for stands, or may.
func (p PrunedStretch) mayStand() bool { return p.Stood && !p.NothingLeft }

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

// instances are those of every generation the run had, the current one first.
func (st *RunState) instances() []string {
	out := []string{st.Instance}
	for _, p := range st.Past {
		out = append(out, instanceOf(p.Instance, p.Pruned))
	}
	return out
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

// stretchFor is the history of one attempt in one generation, made empty when there is
// none yet. There is never a second one: who looks for what an attempt did finds all of
// it in one place, with the keys it ran under. The history of the current attempt may hold
// something before the attempt ends: what a dead try of a job wrote, or an end that came
// after the cancel.
func (st *RunState) stretchFor(instance string, generation, attempt int) *PastState {
	i := len(st.Past)
	for ; i > 0; i-- { // the oldest first: attempts count up, and inside one the generations do
		p := st.Past[i-1]
		if p.Attempt == attempt && p.Generation == generation {
			return p
		}
		if p.Attempt < attempt || p.Attempt == attempt && p.Generation < generation {
			break
		}
	}
	p := &PastState{Instance: instance, Generation: generation, Attempt: attempt}
	st.Past = slices.Insert(st.Past, i, p)
	return p
}

// archive moves records and children to the history of the current attempt.
func (st *RunState) archive(recs []*Stored, children []ChildLink) *PastState {
	p := st.stretchFor(st.Instance, st.Generation, st.Attempt)
	p.Records = append(p.Records, recs...)
	p.Children = append(p.Children, children...)
	return p
}

// maxPage is how many lines a run's page keeps at least, the newest. It is cut back to them
// at twice as many: one write may add thousands, and each cut copies what stays.
const maxPage = 1000

// pageKey begins the key of each line, before its number.
const pageKey = "~page#"

// note writes a line on the run's page: an event no pass ever matches.
func (st *RunState) note(now time.Time, msg string) { st.noteLine(now, EventLine{Msg: msg}) }

// noteLine is note for a line that a program reads too. A full page drops its older
// half; the numbers of the other lines stay.
func (st *RunState) noteLine(now time.Time, line EventLine) {
	st.Seq++
	n := 0
	if last := len(st.Page) - 1; last >= 0 {
		before, _ := strconv.Atoi(strings.TrimPrefix(st.Page[last].Key, pageKey))
		n = before + 1
	}
	if len(st.Page) >= 2*maxPage {
		st.Page = slices.Clone(st.Page[len(st.Page)-maxPage+1:]) // an older copy of the state may share the array
	}
	st.Page = append(st.Page, Record{
		Key:     pageKey + strconv.Itoa(n),
		Kind:    KindEvent,
		Status:  StatusDone,
		Attempt: st.Attempt,
		Output:  mustJSON(line),
		Seq:     st.Seq,
		Ended:   now,
	})
}

// declinesOf are the decline counts, above 0, of the requests among recs and among those of the
// older attempts of this generation: whether one of these has a new key by now.
func (st *RunState) declinesOf(recs []*Stored) map[string]int {
	var out map[string]int
	recs = slices.Clip(recs) // the caller keeps its own
	for _, p := range st.Past {
		if p.Instance == st.Instance {
			recs = append(recs, p.Records...)
		}
	}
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
		BodyKey: p.BodyKey, BodyEnd: p.BodyEnd, BodyKeyed: p.BodyKeyed, BodyTwice: p.BodyTwice, Called: p.Called, Declines: maps.Clone(p.Declines)}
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
