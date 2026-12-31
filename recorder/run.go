package recorder

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// Run is one run as the history keeps it. The engine row's ChangedBy is not
// kept: it belongs to the operator view.
type Run struct {
	ID         workflow.RunID     // the engine's id, the row's key
	Flow       string             // the name of its flow
	Key        string             // the key it was started with
	Version    int                // the version whose body runs it (the pin)
	Instance   string             // the current generation's instance id
	Generation int                // from 1; ContinueAsNew starts the next; 0: not known
	Attempt    int                // from 1; a reset starts the next; 0: not known
	Labels     map[string]string  // as it was started with them
	Source     string             // who started it
	Status     workflow.RunStatus // the last one that is known here
	Err        *Error             // why it failed, changed or was cancelled

	// Output is the run's result after redaction, nil when not kept
	// (WithOutputs); OutputSize is its size before that.
	Output      []byte
	OutputSize  int    // bytes; 0: there is none
	OutputCodec string // the name of the codec that wrote it

	// Input is the run's start input after redaction, nil when not kept
	// (WithInputs); InputSize is its size before that. Only the Reconciler
	// writes it: an Observer never sees an input.
	Input      []byte
	InputSize  int    // bytes; 0: not known yet, or empty
	InputCodec string // the name of the codec that wrote it

	Created time.Time // on the engine's clock; the first notice's time until a copy sets it

	// Ended is when it stopped. For a done or cancelled run it is the
	// engine's time once a copy landed, and the notice's until then. The
	// engine keeps no such time for a failed or changed run, so it is the
	// time of the notice that told of the stop, which a copy of the same
	// stop keeps; it is zero when no notice of that stop was written. It is
	// zero for a run that has not stopped.
	//
	// Where a notice was lost it can be early: a row that knows only a notice
	// keeps its time when a later attempt failed with the same message.
	Ended time.Time

	// At is when the status this row holds was seen, on the writer's clock:
	// the newer status wins (MergeRun).
	At time.Time

	// Copied is when the engine was read for the copy whose status this row
	// last took, on the Reconciler's clock; zero when it never took one.
	Copied time.Time

	// Synced names the engine row the Reconciler last copied in full; ""
	// when it never did, or when a notice changed the status since.
	Synced string

	// Trimmed: the first stage of retention dropped the run's calls.
	Trimmed bool

	// Calls is every call of the run, in Seq order. Store.Run fills it;
	// listings leave it nil.
	Calls []Call
}

// RunWrite is what a Recorder or a Reconciler tells a Store of a run. A field
// of Run that is empty means "not known by this writer". MergeRun says how a
// write lands on the row the store holds, and gives the row to keep: of a
// RunWrite a store keeps that Run and nothing else.
type RunWrite struct {
	Run

	// Kind says who knows it: a notice or a copy.
	Kind WriteKind

	// Wrote is the writer's clock when it made the write. By it MergeRun
	// tells a row whose Copied is ahead of that clock: a copy from a replica
	// whose clock runs fast.
	Wrote time.Time
}

// WriteKind is where a RunWrite comes from, which decides what it may replace
// (MergeRun).
type WriteKind int

// The kinds of a RunWrite.
const (
	// FromNotice is a change of the run's status that an Observer was told
	// of, at At. It can be late, and it does not know the run's generation
	// and attempt. It is the kind of a write that names none.
	FromNotice WriteKind = iota

	// FromCopy is the engine's own state, read from it at Copied. Such a write
	// must have a Copied, and nothing checks that: without it the row counts
	// as one that no copy wrote.
	FromCopy
)

// Error is an error as the history keeps it.
type Error struct {
	Msg  string // its text, after redaction
	Code string // the journal's codes, joined with "+"; "" when not known
}

// Call is one saved record of a run: a call, an event or a kept signal. It
// is found by (Run, Instance, Attempt, Key).
type Call struct {
	Run      workflow.RunID // the run it is of
	Instance string         // the generation that saved it; "" for what is the run's: a kept signal, or a line the library wrote on the run's page
	Attempt  int            // the run's attempt that made it
	Key      string         // its position, "charge#0"
	ID       string         // the author's id, or a kept signal's name
	Kind     journal.Kind   // a Do, a Sleep, a signal, ...
	Action   string         // the action's name for a Do, the signal for a Wait, the flow for a Call or Spawn; "" for the others
	Status   journal.Status // running, retry, done or failed, ...
	// Unknown: it failed, and its effect may have happened all the same: no try
	// got a definite answer, or one did that does not speak for an earlier try
	// (Unsure, or the action said no before it read its key). A failed call
	// without it is a plain no.
	Unknown bool
	// Unsure: an earlier try of a call that sends no key may have acted, so one
	// that is done may have acted twice.
	Unsure  bool
	Child   string // a Call's child run key
	Tries   int    // its tries that ended
	Snoozes int    // how often it asked to be tried later (workflow.Snooze)

	// Output is the call's result, event line or signal after redaction,
	// nil when not kept; OutputSize is its size before that. The end of a
	// child or a group is never kept, only its size (Redactor says why).
	Output      []byte
	OutputSize  int    // bytes; 0: there is none
	OutputCodec string // the name of the codec that wrote it

	Err     *Error    // the error of its last try, nil when it has none
	Started time.Time // when its first try started
	Ended   time.Time // when it finished; zero: it has not
	Seq     int64     // the engine's order of creation within the run

	// At is when this state of the call was seen, on the writer's clock.
	At time.Time
}

// Finished reports whether the call will not run again in its attempt.
func (c Call) Finished() bool {
	return c.Status == journal.StatusDone || c.Status == journal.StatusFailed
}

// Head is what the Reconciler compares with the engine's row.
type Head struct {
	Status     workflow.RunStatus // as Run.Status
	Version    int                // as Run.Version
	Instance   string             // as Run.Instance
	Generation int                // as Run.Generation
	Attempt    int                // as Run.Attempt
	At         time.Time          // as Run.At
	Synced     string             // as Run.Synced
}

// Clone returns a deep copy.
func (r Run) Clone() Run {
	r.Labels = maps.Clone(r.Labels)
	r.Err = r.Err.clone()
	r.Output = slices.Clone(r.Output)
	r.Input = slices.Clone(r.Input)
	if r.Calls != nil {
		calls := make([]Call, len(r.Calls))
		for i, c := range r.Calls {
			calls[i] = c.Clone()
		}
		r.Calls = calls
	}
	return r
}

// Clone returns a deep copy.
func (c Call) Clone() Call {
	c.Err = c.Err.clone()
	c.Output = slices.Clone(c.Output)
	return c
}

func (e *Error) clone() *Error {
	if e == nil {
		return nil
	}
	c := *e
	return &c
}

// CallIdentity is a call's identity within its run: two writes of one
// identity are of one call.
type CallIdentity struct {
	Instance string // as Call.Instance
	Attempt  int    // as Call.Attempt
	Key      string // as Call.Key
}

// Identity is the call's identity within its run.
func (c Call) Identity() CallIdentity {
	return CallIdentity{Instance: c.Instance, Attempt: c.Attempt, Key: c.Key}
}

// SortCalls orders calls as Store.Run returns them: by Seq, then instance,
// attempt and key.
func SortCalls(calls []Call) {
	slices.SortStableFunc(calls, func(a, b Call) int {
		switch {
		case a.Seq != b.Seq:
			return cmp.Compare(a.Seq, b.Seq)
		case a.Instance != b.Instance:
			return cmp.Compare(a.Instance, b.Instance)
		case a.Attempt != b.Attempt:
			return cmp.Compare(a.Attempt, b.Attempt)
		}
		return cmp.Compare(a.Key, b.Key)
	})
}
