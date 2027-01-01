package journal

import (
	"cmp"
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

// Which question to ask of a record. Several sound alike, and the wrong one in new code can
// pay twice. "x" is yes. A Run answers as a Do with no key does, but for sends, which is no.
//
//	                                  unknown  no  partial  looks  stands  bare  byInput  matched  speaks  sends  gaveBack
//	Do, Keyed: done                      .     .      .       .      x      .       x        x       x       x       x
//	  refused                            .     x      .       .      .      .       .        x       x       x       .
//	  refused, its key not read          .     x      .       .      .      .       .        x       .       x       .
//	  refused, after a try with no word  x     .      x       .      x      .       x        x       x       x       x
//	  no answer                          x     .      x       .      x      .       x        x       x       x       x
//	Do, no key: done                     .     .      .       .      x      x       .        .       .       .       x
//	  refused                            .     x      .       .      .      .       .        .       .       .       .
//	  refused, after a try with no word  x     .      x       .      x      x       .        .       .       x       x
//	  no answer                          x     .      x       .      x      x       .        .       .       .       x
//	Do, ReadOnly or NoEffect: done       .     .      .       x      .      .       .        .       .       .       .
//	  refused                            .     x      .       x      .      .       .        .       .       .       .
//	  no answer                          x     .      .       x      .      .       .        .       .       .       .
//	Call: done                           .     .      .       .      x      .       x        x       x       x       x
//	  done, and its child left nothing   .     .      .       .      .      .       .        x       x       x       x
//	  refused, and nothing is left       .     x      .       .      .      .       .        x       x       x       .
//	  failed, and it took all back       x     .      .       .      x      .       x        x       x       x       .
//	  failed, and something is left      x     .      x       .      x      .       x        x       x       x       x
//	Spawn: done                          .     .      .       .      x      .       x        .       .       .       x
//
//	unknown   Unknown: nobody can say whether it happened
//	no        Declined: a no to all its tries, so a new try needs a new key
//	partial   IsPartial: the flow must not take its error for a no to the whole call
//	looks     OnlyLooks: it was made to change nothing; hasNoEffect asks what came of it, so of a Call too
//	stands    mayStand: it did something, or may have; isStandingEffect leaves out waits, sleeps and events
//	bare      isEffectWithoutKey: it stands or may, and sent again it is done twice
//	byInput   hasInputKey: it stands or may, and another input sends it again under another key
//	matched   hasMatchedKey: it has a key that an answer can be matched by
//	speaks    SpeaksForKey: its end is the answer to all that was sent under the key, by older attempts too
//	sends     maySendKey: a try of it may have sent its key
//	gaveBack  mayHaveGivenBack: made with Compensating, it undid the other call, or may have
//
// Whether what stands was given back is no question to a record: ask View.Stands.

// SchemaVersion is the version of the saved format this package writes, and the highest
// that it reads (SavedFormat). A release that adds a field raises it when an older program
// must not write the run back without that field.
const SchemaVersion = 1

// SavedFormat is the number of the format, saved beside the state it speaks of. It is always
// written as SchemaVersion, the one of the program that wrote last. A state with a higher
// number is not read: this program does not know all that is in it, and would lose that when
// it writes the state back. A store takes that as it takes a damaged state, so workers of an
// older release leave the run to those of the newer one.
type SavedFormat struct{}

// MarshalJSON implements json.Marshaler.
func (SavedFormat) MarshalJSON() ([]byte, error) { return []byte(strconv.Itoa(SchemaVersion)), nil }

// UnmarshalJSON implements json.Unmarshaler.
func (*SavedFormat) UnmarshalJSON(b []byte) error {
	var n int
	if err := json.Unmarshal(b, &n); err != nil {
		return err
	}
	if n > SchemaVersion {
		return fmt.Errorf("journal: a newer release saved this, in format %d, and this one reads up to %d: update the program", n, SchemaVersion)
	}
	return nil
}

// Record is one saved call, or one kept signal. A pass finds it by Key; it
// is saved as running before its work starts, so after a crash a running
// record says "this may or may not have happened".
type Record struct {
	Key  string `json:"key"`  // the position, "page#3": id and count, unique among the current records; never sent outside
	ID   string `json:"id"`   // the author's id, or a kept signal's name
	Kind Kind   `json:"kind"` // which kind of call it is, or signal
	// Action is what the call is, part of the match: the action's name for a
	// Do, the signal for a Wait, the cases for a Select, the child flow for a
	// Call or Spawn; "" for Run, Sleep and Event.
	Action  string `json:"action,omitempty"`
	Status  Status `json:"status"`  // where the call is; a kept signal is done
	Attempt int    `json:"attempt"` // the run's attempt that made it
	// Request is the identity the call's decline count is kept under: a Do's
	// "<instance>/<id>~h<h>#<k>", or a Call child's key without its own
	// decline suffix. "" where no count is kept.
	Request string `json:"request,omitempty"`
	// Meant is the Request that a Do or a Call would have had that ended before it sent
	// anything: its input could not be saved, or the time of the child was over. It was never
	// sent and no key is made of it. It says which work of an older attempt the call stands
	// for, since a reset may bring the calls in another order. "" for every other call, and
	// where no try could hash the input.
	Meant    string `json:"meant,omitempty"`
	Child    string `json:"child,omitempty"`    // a Call's child run key
	Definite bool   `json:"definite,omitempty"` // the last outcome was an answer: a success, a failure marked Permanent, or a try that was never sent
	// Unsure: an earlier try of a call that sends no key may have acted. No
	// later answer settles that, so until the call is done it is unknown,
	// whatever Definite says, and a done one may have acted twice. For a call that
	// sends one, see KeyUse.
	Unsure bool `json:"unsure,omitempty"`
	// KeyUse is what the tries of a Keyed Do that is not done left under its key: ""
	// for a call that is done, that sends no key, or whose last answer came under it.
	KeyUse   KeyUse `json:"keyUse,omitempty"`
	ReadOnly bool   `json:"readOnly,omitempty"` // the call only reads
	Keyed    bool   `json:"keyed,omitempty"`    // a Do whose action sends its CallKey to its provider
	// NoEffect: a Do whose action changes nothing outside the run, or a Call whose
	// child told that nothing of it stands. There is nothing to undo or repeat.
	NoEffect    bool         `json:"noEffect,omitempty"`
	NothingLeft bool         `json:"nothingLeft,omitempty"` // a Call whose child told so: ChildEnd.NothingLeft
	Untold      []string     `json:"untold,omitempty"`      // a Call: what its child told as ChildEnd.Untold
	UntoldMore  int          `json:"untoldMore,omitempty"`  // a Call: what its child told as ChildEnd.UntoldMore
	Left        LeftState    `json:"left,omitempty"`        // a Call: what its child told as ChildEnd.Left
	Detached    bool         `json:"detached,omitempty"`    // a Call or Spawn whose children outlive the parent
	Compensates string       `json:"compensates,omitempty"` // the key of the call this one undoes
	Reclaims    int          `json:"reclaims,omitempty"`    // how often a claim found it running after a lost lease
	Codec       string       `json:"codec,omitempty"`       // the name of the codec of Canon and Input, and of Output unless OutCodec names another
	OutCodec    string       `json:"outCodec,omitempty"`    // the name of the codec of Output (OutputCodec)
	InputFP     string       `json:"fp,omitempty"`          // "<scheme>:<hex>" of the plain canonical input
	Canon       []byte       `json:"canon,omitempty"`       // the canonical input, through the codec
	Input       []byte       `json:"-"`                     // the input for the run page and undo: kept apart, never read by a pass
	Output      []byte       `json:"out,omitempty"`         // the result, a signal's payload or an event's line, through the codec
	Err         *SavedError  `json:"err,omitempty"`         // why the last try that failed did; nil once the call is done
	Tries       int          `json:"tries,omitempty"`       // tries that ended
	TryErrs     []SavedError `json:"tryErrs,omitempty"`     // each failed try's error, the newest MaxTryErrs
	Snoozes     int          `json:"snoozes,omitempty"`     // how often it asked to be tried later; Tries does not count these
	WakeAt      time.Time    `json:"wake,omitzero"`         // a sleep's end, a backoff's end, a wait's deadline
	Reached     time.Time    `json:"reached,omitzero"`      // when a wait was first reached, by the clock of its host
	OnChildren  bool         `json:"onChildren,omitempty"`  // a wait or select for the children of a Spawn too: its deadline stands still while the run is changed
	Took        string       `json:"took,omitempty"`        // the key of the signal record a wait, select or call took
	DeliveryID  string       `json:"delivery,omitempty"`    // a kept signal: the id it was sent with; a second one with it is dropped
	Writer      string       `json:"writer,omitempty"`      // who built Output, named when it does not decode: a version and Go type, or a signal's sender
	Offered     bool         `json:"offered,omitempty"`     // a kept signal that came after its wait was reached: an answer, or one a reset kept again. It passes every SinceReached
	At          time.Time    `json:"at,omitzero"`           // a kept signal: when it was kept, by the store's clock or its sender's, for deadlines; Seq says which came first
	Seq         int64        `json:"seq"`                   // the store's order of creation: a reset splits by it, signals are taken in it; never for matching
	Started     time.Time    `json:"started,omitzero"`      // when its first try began; for a call that has none, when it was reached
	Ended       time.Time    `json:"ended,omitzero"`        // when it was done, or failed for good; of a compensation by the store's clock, when it has one
	// Kept is when the store first saved a call with an effect, before it began, by the
	// store's own clock and never later than that. What is compared with when a refund was
	// made is this, since Started comes from the clock of the host. Zero from a store
	// without a clock of its own.
	Kept time.Time `json:"kept,omitzero"`

	wentOn bool // a Call or Spawn with a child that went on since it told (Stretch.sinceWentOn); never saved
}

// began is the earliest the call can have acted, by the clock that refunds and the ends
// of runs are timed by; zero when nobody saved it.
func (r Record) began() time.Time {
	if r.Kept.IsZero() {
		return r.Started
	}
	return r.Kept
}

// KeyUse is what is known of the key of a Keyed call that is not done.
type KeyUse string

const (
	// KeyOpen: a try may have done its work and got no answer, and no later try got one
	// under the key. The work may have happened, whatever a later try says that did
	// not read the key: only a success or a no under the key settles it. A try counts
	// also when it never read the key, since a Keyed action may be safe without it.
	KeyOpen KeyUse = "open"
	// KeyUnread: the last try said a definite no without reading the key, so it speaks for
	// itself and for no try, of this attempt or an older one, whose key is open.
	KeyUnread KeyUse = "unread"
)

// IsKeyOpen reports whether a try of a Keyed call may have done its work, and no
// answer came under its key. A record that still says running was cut off, and nobody
// saved whether that try read the key.
func (r Record) IsKeyOpen() bool {
	return r.KeyUse == KeyOpen || r.Status == StatusRunning && r.Keyed && !r.hasNoEffect()
}

// StoodName names the call in Begun.Stood: its request, or for a Run, which has none,
// its place.
func (r Record) StoodName() string { return cmp.Or(r.Request, r.Key) }

// MaxTryErrs is how many failed tries' errors a record keeps.
const MaxTryErrs = 10

// OutputCodec is the name of the codec that wrote Output.
func (r Record) OutputCodec() string { return cmp.Or(r.OutCodec, r.Codec, JSONCodec) }

// isUnasked reports whether the call ended before it had a request: its input could not be
// saved, or the time of a child was over before it was started. A Do whose time was over
// before it was reached has its request all the same. An unasked call sent nothing and says
// nothing of what its place asked for. What it would have asked for is its Meant.
func (r Record) isUnasked() bool {
	return (r.Kind == KindDo || r.Kind == KindCall) && r.Request == ""
}

// isUnnamed reports whether nobody can say what an unasked call would have asked for. Then
// only its place is left, and an older call at that place tells it.
func (r Record) isUnnamed() bool { return r.isUnasked() && r.Meant == "" }

// isNamed reports whether the call says what it asked for, or would have, or may have
// children without that.
func (r Record) isNamed() bool { return r.Request != "" || r.Meant != "" || r.Kind == KindSpawn }

// Finished reports whether the call will not run again on its own.
func (r Record) Finished() bool { return r.Status == StatusDone || r.Status == StatusFailed }

// RunsOrWaits reports whether the record is one that ends job retry: any
// call but an Event, which runs nothing.
func (r Record) RunsOrWaits() bool { return r.Kind != KindEvent && r.Kind != KindSignal }

// Unknown reports whether the call's effect may or may not have happened: it
// started and has no definite answer, or had a try that no answer settles.
func (r Record) Unknown() bool {
	switch r.Kind {
	case KindDo, KindRun, KindCall, KindSpawn:
		return r.Status != StatusDone && (!r.Definite || r.Unsure || r.IsKeyOpen())
	}
	return false
}

// Declined reports whether the call ended on a definite no that speaks for all
// its tries, after which a call made again needs a new key, unless an older attempt did
// the work under this one.
func (r Record) Declined() bool {
	return r.Status == StatusFailed && r.Definite && !r.Unsure && !r.IsKeyOpen()
}

// IsPartial reports whether the saved error of a failed call must not be taken for a no
// to the whole call, whatever Err.Code says: that code speaks for the last try alone, and
// the call may have acted. The flow and an After hear AsPartial of the code then.
func (r Record) IsPartial() bool {
	if r.Err == nil {
		return false
	}
	if c := r.Err.End; c != nil && !c.Definite && !c.NoEffect && !c.NothingLeft {
		return true // nobody said what the child left: an end from before that was saved
	}
	if !r.Unknown() {
		return false
	}
	// A definite no speaks for its own try alone, and an earlier one may have acted. The
	// error of another run that the action returned as it was may be a no, and the action
	// never said that it did nothing itself.
	return r.Definite || r.Err.End == nil && !r.ReadOnly && !r.NoEffect
}

// EventLine is an Event's saved line, and the form of the lines the library
// writes on a run's page.
type EventLine struct {
	Msg   string         `json:"msg"`             // the words, for people
	Attrs map[string]any `json:"attrs,omitempty"` // a flow's Event: its Attrs, by name
	// Code says what a line of the library's own is about, for a program that
	// must not depend on the words of Msg. "": a flow's Event, or a line that
	// only people read.
	Code LineCode `json:"code,omitempty"`
}

// LineCode is what a line that the library wrote on a run's page is about.
type LineCode string

const (
	// LineCancelledWithParent: a live child was cancelled because the run ended.
	LineCancelledWithParent LineCode = "cancelled-with-parent"
	// LineCancelledWithGeneration: a live child was cancelled because the run
	// continued as new.
	LineCancelledWithGeneration LineCode = "cancelled-with-generation"
)

// hasNoEffect reports whether the call changed nothing outside the run: it only
// read, or its action says it has no effect. Undo and the reset preview count no
// effect for it.
func (r Record) hasNoEffect() bool { return r.ReadOnly || r.NoEffect }

// OnlyLooks reports whether the call was made to change nothing, as its action or its
// options say. Of a Call NoEffect says what became of its child, and not what the call was
// made for: a refund by a child that the bank refused changed nothing, and was no look.
func (r Record) OnlyLooks() bool { return r.Kind != KindCall && r.hasNoEffect() }

// mayHaveGivenBack reports whether the call undid the one it Compensates, or may have, by
// its own answer; mayHaveUndone knows the later ones too. A Call that is done undid it whatever
// its child did: a child that finds the money back already changes nothing. One that failed
// undid nothing when its child told that nothing of its work is left: it took its refund back.
// A call that only reads, by its own options, undoes nothing: a flow may look first and be
// refused the refund after it.
func (r Record) mayHaveGivenBack() bool {
	if r.Compensates == "" || r.Kind != KindCall {
		return r.Compensates != "" && r.mayStand()
	}
	return r.Status == StatusDone || r.mayStand() && !r.NothingLeft
}

// triesToUndo reports whether the call was made to undo the one it Compensates, whatever
// became of it. A look on the ctx of Compensating was not.
func (r Record) triesToUndo() bool { return r.Compensates != "" && !r.OnlyLooks() }

// isEffect reports whether a call may be compensated.
func (r Record) isEffect() bool { return r.Kind == KindDo || r.Kind == KindRun || r.Kind == KindCall }

// mayStand reports whether the call did something, or may have: it is done, or
// nobody knows, and it is not one that changes nothing. This is the one test of
// an effect that is done or may be; the predicates below add which calls they
// mean.
func (r Record) mayStand() bool {
	return !r.hasNoEffect() && (r.Status == StatusDone || r.Unknown())
}

// isStandingEffect reports whether the call has an effect, or started children,
// that is done or may be.
func (r Record) isStandingEffect() bool {
	return (r.isEffect() || r.Kind == KindSpawn) && r.mayStand()
}

// isEffectWithoutKey reports whether the call's effect is done or unknown and has
// nothing to dedupe it when it is sent again.
func (r Record) isEffectWithoutKey() bool {
	return (r.Kind == KindDo && !r.Keyed || r.Kind == KindRun) && r.mayStand()
}

// hasInputKey reports whether the call has an effect that stands or may, under a
// key that another input changes.
func (r Record) hasInputKey() bool {
	keyed := r.Kind == KindDo && r.Keyed || r.Kind == KindCall || r.Kind == KindSpawn
	return keyed && r.Compensates == "" && r.mayStand()
}

// hasMatchedKey reports whether the call sent a key that a later answer can be
// matched by: a child's key is matched by its store, always.
func (r Record) hasMatchedKey() bool { return r.Request != "" && (r.Keyed || r.Kind == KindCall) }

// SpeaksForKey reports whether what the call ended with is an answer to its key: then it
// speaks for every try that was sent under it, of an older attempt too. It is none when
// the action sends no key, did not read it, or only looks (ReadOnly, NoEffect), which one
// and the same call may do in one attempt and not in another: the code changes between
// them, or a setting picks another provider. Such a no settles nothing that was sent under
// the key, and gives no reason for a new one. A child answers for all that it ever did.
//
// Every reader that lets one attempt speak for another asks this, and none reads Keyed or
// KeyUse for it. Whether both named the same action is another question: what one action
// answers says nothing of what another did.
func (r Record) SpeaksForKey() bool {
	return r.hasMatchedKey() && (r.Kind == KindCall || !r.hasNoEffect() && r.KeyUse != KeyUnread)
}

// maySendKey reports whether a try of the call may have sent its key: its action does, or
// it is a Do of which an earlier try may have acted, whose action may have sent it until
// the code took that promise back.
func (r Record) maySendKey() bool {
	return r.hasMatchedKey() || r.Kind == KindDo && r.Request != "" && r.Unsure
}

// mayHaveUndone reports whether the call, a record of stretch s, undid the effect it
// Compensates, or may have, with what its later tries answered: a try of which nobody heard
// undid nothing when the same key got a no after it. It is the one test of a refund: what this
// says no to gives nothing back, and its link makes no other call a compensation.
func (r Record) mayHaveUndone(s Stretch, no declinedKeys) bool {
	return r.mayHaveGivenBack() && (r.Status == StatusDone || r.canHaveHappened(s, no))
}

// canHaveHappened reports whether the call, a record of stretch s, did its work
// or may have, with what its later tries answered: no holds the keys whose
// latest answer was a definite no. A call that never got as far as its key sent
// nothing.
func (r Record) canHaveHappened(s Stretch, no declinedKeys) bool {
	switch {
	case !r.mayStand():
		return false
	case r.Status == StatusDone:
		return true
	case r.isUnasked():
		return false
	}
	return !no.answers(r, s)
}
