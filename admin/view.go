package admin

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// Run is a run as the admin shows it.
type Run struct {
	ID          workflow.RunID     `json:"id"`                    // names the run in every operation
	Flow        string             `json:"flow"`                  // the flow it runs
	Key         string             `json:"key,omitempty"`         // the key it was started with
	Status      workflow.RunStatus `json:"status"`                // how it stands: queued, running, waiting, failed, changed, done or cancelled
	Pin         int                `json:"pin"`                   // the version whose body runs it
	Version     int                `json:"version"`               // the version its current generation started on
	Generation  int                `json:"generation"`            // counts the times it went on as new, from 1
	Attempt     int                `json:"attempt"`               // counts its resets, from 1
	Queue       string             `json:"queue,omitempty"`       // "" is the default queue
	Priority    int                `json:"priority,omitempty"`    // a higher one is taken first in its queue
	Labels      map[string]string  `json:"labels,omitempty"`      // only WithLabels
	Source      string             `json:"source,omitempty"`      // who or what started it, such as "schedule:nightly"
	Dry         bool               `json:"dry,omitempty"`         // a rehearsal: its actions change nothing outside
	Tick        time.Time          `json:"tick,omitzero"`         // the time of the schedule it was started for
	DueAt       time.Time          `json:"dueAt,omitzero"`        // queued or waiting: when a worker may take it; a waiting run without it waits for a signal
	Node        string             `json:"node,omitempty"`        // running: the worker that has it
	LeaseEnd    time.Time          `json:"leaseEnd,omitzero"`     // running: until when that worker has it, unless it renews
	CancelAsked bool               `json:"cancelAsked,omitempty"` // somebody cancelled it while it ran: it ends when its worker sees that
	WaitingFor  string             `json:"waitingFor,omitempty"`  // what it waits for, in words
	Records     int                `json:"records"`               // how many calls and kept signals its attempt saved
	// Parent is the run whose Call or Spawn started it; blank when the caller may not see it.
	// RunDetail leaves it out when that run is gone and a later one has its id, which a list
	// does not look for.
	Parent workflow.RunID `json:"parent,omitempty"`
	// ChangedBy is the child run that stopped this run as changed (the
	// engine's RunRow.ChangedBy); blank when the caller may not see it.
	ChangedBy workflow.RunID  `json:"changedBy,omitempty"`
	Error     *Error          `json:"error,omitempty"`    // why it failed or stopped
	Created   time.Time       `json:"created,omitzero"`   // when it was started
	Ended     time.Time       `json:"ended,omitzero"`     // when it was done or cancelled; a failed run has not ended
	Output    json.RawMessage `json:"output,omitempty"`   // only WithPayloads
	Progress  json.RawMessage `json:"progress,omitempty"` // the last value of workflow.Progress; only WithPayloads
}

// Error is a saved error: its text and its codes.
type Error struct {
	Message string    `json:"message"`        // the error's text, as the code returned it
	Code    string    `json:"code,omitempty"` // the codes, joined with "+"
	Try     int       `json:"try,omitempty"`  // which try of the call it came from; 0 for a final error
	At      time.Time `json:"at,omitzero"`    // when that try failed
	// Since stands beside a text that names what was not given back, which was so when the run
	// ended: what came after is not in it. Whoever shows the text shows this too, or a person
	// gives the same money back twice.
	Since string `json:"since,omitempty"`
}

// maybeBack is Error.Since. The page reads none of the runs above, so it says that something
// may be back, and not what.
const maybeBack = "That was so when the run ended, and some of it may be back since. Before you pay or give back by hand, let the topmost run stop " +
	"(this one, or the one that its parents lead to), since it may still give things back itself. Then ask undo.Plan of it what stands."

// Call is one saved record of a run: a call, a wait, a child, a kept signal.
type Call struct {
	Key    string         `json:"key"`              // its position, "charge#0"
	ID     string         `json:"id"`               // the id the code gives it; of a kept signal its name
	Kind   journal.Kind   `json:"kind"`             // what sort of call it is: "do", "run", "wait" and so on
	Action string         `json:"action,omitempty"` // the action, signal or child flow it names
	Status journal.Status `json:"status"`           // how it stands: "running", "waiting", "done", "failed", or "retry" and "snooze" before its next try
	// Unknown: it failed, and its effect may have happened all the same: no try
	// got a definite answer, or one did that does not speak for an earlier try
	// (Unsure, or the action said no before it read its key). A failed call
	// without it is a plain no.
	Unknown bool `json:"unknown,omitempty"`
	// Unsure: an earlier try of a call that sends no key may have acted, so one
	// that is done may have acted twice.
	Unsure bool `json:"unsure,omitempty"`
	// Doubt says in words what Status leaves out, for a page to show beside it:
	// "may have happened", "may have happened twice", "an earlier try may have
	// acted". Empty: Status says it all.
	Doubt       string          `json:"doubt,omitempty"`
	NoEffect    bool            `json:"noEffect,omitempty"`    // it changed nothing outside the run
	Attempt     int             `json:"attempt"`               // the attempt of the run that made it
	Child       string          `json:"child,omitempty"`       // a Call's child, by its key
	Keyed       bool            `json:"keyed,omitempty"`       // its action sends a key, so that the provider does the work once
	ReadOnly    bool            `json:"readOnly,omitempty"`    // it only reads, so it can run twice
	Detached    bool            `json:"detached,omitempty"`    // its children go on when this run ends
	Compensates string          `json:"compensates,omitempty"` // the key of the call it undoes
	Tries       int             `json:"tries,omitempty"`       // how many tries have ended
	Reclaims    int             `json:"reclaims,omitempty"`    // how often its worker was lost while it ran
	Snoozes     int             `json:"snoozes,omitempty"`     // how often it asked to be called again later
	Error       *Error          `json:"error,omitempty"`       // why it failed
	TryErrors   []Error         `json:"tryErrors,omitempty"`   // the errors of its failed tries, the newest ones
	WakeAt      time.Time       `json:"wakeAt,omitzero"`       // when a sleep, a pause between tries or a wait is over
	Took        string          `json:"took,omitempty"`        // the key of the signal it took
	DeliveryID  string          `json:"deliveryId,omitempty"`  // a signal's id: a second one with the same id is dropped
	At          time.Time       `json:"at,omitzero"`           // a signal: when it was kept
	Started     time.Time       `json:"started,omitzero"`      // when its first try began
	Ended       time.Time       `json:"ended,omitzero"`        // when it was done or failed for good
	Input       json.RawMessage `json:"input,omitempty"`       // only WithPayloads
	Output      json.RawMessage `json:"output,omitempty"`      // only WithPayloads
}

// Attempt is an attempt a reset ended.
type Attempt struct {
	N      int                `json:"n"`              // counts from 1
	From   string             `json:"from"`           // the call the reset started at
	Status workflow.RunStatus `json:"status"`         // the run's status when it was reset
	Ended  time.Time          `json:"ended,omitzero"` // when it was reset
}

// Child is a child run a Call or Spawn started.
type Child struct {
	Run      workflow.RunID `json:"run"`                // the child
	Record   string         `json:"record"`             // the key of the Call or Spawn that started it
	Detached bool           `json:"detached,omitempty"` // it goes on when this run ends
}

// Past is what an ended attempt or generation left behind.
type Past struct {
	Attempt    int    `json:"attempt"`             // the attempt
	Generation int    `json:"generation"`          // the generation
	Calls      []Call `json:"calls"`               // the first DefaultLimit
	CallsTotal int    `json:"callsTotal"`          // how many calls it saved
	Continued  bool   `json:"continued,omitempty"` // it ended by going on as new, not by a reset
	// Pruned: the retention deleted its calls, so an empty list does not say that
	// it did nothing.
	Pruned bool `json:"pruned,omitempty"`
}

// SignalWait is a signal that a run waits for now, the question an operator can answer.
// A Select has one for each of its signals, all with the same Key and AnswerID.
type SignalWait struct {
	Key    string    `json:"key"`            // of the wait, "approval#0"
	Signal string    `json:"signal"`         // the signal it takes
	Until  time.Time `json:"until,omitzero"` // its deadline; zero: none
	// AnswerID is the delivery id of an answer to this wait. Send the signal with it, and
	// the answer counts for this question only: once the run has gone on, or the deadline
	// has passed, it is refused with journal.ErrNotWaiting (409 on the API). Without it a
	// late answer is kept, and the next wait of the same signal takes it.
	AnswerID string `json:"answerId"`
}

// RunDetail is a run with its history and what to do about it.
type RunDetail struct {
	Run
	// History says whether Calls were read: false on a backend without the
	// view ability, where only the row is known.
	History bool `json:"history"`
	// Job: it saved no call that runs or waits, so it is a plain job. A stopped
	// one is never resumed: a reset from "~body" runs it again. BodyUnknown:
	// one that stopped may have done its work all the same; a stopped job
	// without it did none.
	Job         bool   `json:"job,omitempty"`
	BodyUnknown bool   `json:"bodyUnknown,omitempty"` // see Job
	Calls       []Call `json:"calls,omitempty"`       // one page of the calls, see CallsFrom
	// CallsTotal is how many calls the run saved, CallsFrom the index of
	// the first one in Calls, CallsNext the From of the next page (0: none).
	CallsTotal int       `json:"callsTotal,omitempty"`
	CallsFrom  int       `json:"callsFrom,omitempty"` // 0 on the first page
	CallsNext  int       `json:"callsNext,omitempty"` // 0 on the last page
	Untaken    []string  `json:"untaken,omitempty"`   // kept signals no wait took yet
	UndoBegan  bool      `json:"undoBegan,omitempty"` // an undo of it began: calls that show as done may have been given back since, which undo.Plan tells
	Attempts   []Attempt `json:"attempts,omitempty"`  // the attempts that resets ended
	Children   []Child   `json:"children,omitempty"`  // the first MaxLimit, and on the API only those the caller may see
	Past       []Past    `json:"past,omitempty"`      // the newest MaxPast
	Events     []Call    `json:"events,omitempty"`    // what the library wrote on the run's page, the newest DefaultLimit
	// ChildrenTotal, PastTotal and EventsTotal count them all.
	ChildrenTotal int             `json:"childrenTotal,omitempty"`
	PastTotal     int             `json:"pastTotal,omitempty"`   // how many there are, Past shows the newest
	EventsTotal   int             `json:"eventsTotal,omitempty"` // how many there are, Events shows the newest
	Input         json.RawMessage `json:"input,omitempty"`       // only WithPayloads
	Advice        *Advice         `json:"advice,omitempty"`      // what to do about it; only a failed or changed run has one
	Limit         *LimitWait      `json:"limit,omitempty"`       // a queued run that waits at a full limit
	CancelWait    *CancelWait     `json:"cancelWait,omitempty"`  // a running run that was asked to cancel
	Waits         []SignalWait    `json:"waits,omitempty"`       // a waiting run: the signals from outside it waits for

	running []string // the keys of the calls in flight, in the order they were made

	undos []journal.Record // the compensations that are done, or may be, in the order they were made
	// failed is the key of the failed call a failed run's error came from ("":
	// its code returned an error of its own). failedLater: that call was made
	// after everything in undos, and all of those are done, so a reset from it
	// goes only forward.
	failed      string
	undone      bool // an undo of its current attempt began
	failedLater bool
	// notBack are the calls of which a refund is done, and something is not known to be given
	// back all the same: what the library says of it (nobodyKnows, stillRuns, someStands).
	notBack map[string]string
	// fromStart says what came of planning a reset from the start, for a run with undos: nil
	// when it is allowed, and a *journal.ForwardError lists the ways on.
	fromStart error
}

// errorOf is a saved error as shown.
func errorOf(e *journal.SavedError) *Error {
	if e == nil {
		return nil
	}
	out := &Error{Message: e.Msg, Code: e.Code, Try: e.Try, At: e.At}
	if e.ListsWhatIsLeft() {
		out.Since = maybeBack
	}
	return out
}

// runOf is a run row as shown.
func (a *Admin) runOf(row backend.RunRow) Run {
	r := Run{ID: row.ID, Flow: row.Flow, Key: row.Key, Status: row.Status, Pin: row.Pin, Version: row.Version,
		Generation: row.Generation, Attempt: row.Attempt, Queue: row.Queue, Priority: row.Priority,
		Source: row.Source, Dry: row.Dry, Tick: row.Tick, DueAt: row.DueAt, Node: row.Node, LeaseEnd: row.LeaseEnd,
		CancelAsked: row.CancelAsked, WaitingFor: waitsFor(row), Records: row.Records, Error: errorOf(row.Err),
		Created: row.Created, Ended: row.Ended}
	if row.Parent != nil {
		r.Parent = row.Parent.Run
	}
	r.ChangedBy = row.ChangedBy
	if a.opt.labels {
		r.Labels = row.Labels
	}
	if a.opt.payloads {
		r.Output = payload(row.Output)
		r.Progress = payload(row.Progress)
	}
	return r
}

// callOf is a record as shown.
func (a *Admin) callOf(rec journal.Record, input []byte) Call {
	c := Call{Key: rec.Key, ID: rec.ID, Kind: rec.Kind, Action: rec.Action, Status: rec.Status, Attempt: rec.Attempt,
		Child: rec.Child, Keyed: rec.Keyed, ReadOnly: rec.ReadOnly, NoEffect: rec.NoEffect, Detached: rec.Detached, Compensates: rec.Compensates,
		Tries: rec.Tries, Reclaims: rec.Reclaims, Snoozes: rec.Snoozes, Error: errorOf(rec.Err), WakeAt: rec.WakeAt,
		Took: rec.Took, DeliveryID: rec.DeliveryID, At: rec.At, Started: rec.Started, Ended: rec.Ended}
	if !rec.ReadOnly && !rec.NoEffect {
		c.Unknown, c.Unsure = rec.Status == journal.StatusFailed && rec.Unknown(), rec.Unsure
		c.Doubt = doubtOf(c)
	}
	for i := range rec.TryErrs {
		c.TryErrors = append(c.TryErrors, *errorOf(&rec.TryErrs[i]))
	}
	if a.opt.payloads {
		c.Input = payload(input)
		c.Output = payload(rec.Output)
	}
	return c
}

// doubtOf is a call's Doubt, from its other fields.
func doubtOf(c Call) string {
	switch {
	case c.Unknown:
		return "may have happened"
	case c.Unsure && c.Status == journal.StatusDone:
		return "may have happened twice"
	case c.Unsure:
		return "an earlier try may have acted"
	}
	return ""
}

// payload is saved bytes as JSON: as they are when they are JSON (the JSON
// codec), else a note naming their size, since another codec's bytes (an
// encrypted one) mean nothing on a page.
func payload(b []byte) json.RawMessage {
	if len(b) == 0 {
		return nil
	}
	if json.Valid(b) {
		return json.RawMessage(b)
	}
	note, _ := json.Marshal(fmt.Sprintf("(%d bytes, not JSON: sealed by the codec)", len(b)))
	return note
}

// waitsFor says what a run waits for, a full limit first. Who holds that is
// RunDetail.Limit's to say: it may be a run the caller may not see.
func waitsFor(row backend.RunRow) string {
	if row.FullKey != "" {
		return "a slot of limit " + row.FullKey
	}
	return waitingFor(row.Waits)
}

// signalWaits are the signals from outside that a parked run waits for. The library's
// own, such as the end of a child, are nobody's to answer.
func signalWaits(row backend.RunRow) (out []SignalWait) {
	if row.Status != workflow.StatusWaiting {
		return nil
	}
	for _, w := range row.Waits {
		if _, own := journal.AddressOf(w.Signal); w.Signal != "" && !own {
			out = append(out, SignalWait{Key: w.Key, Signal: w.Signal, Until: w.Until, AnswerID: journal.AnswerID(row.Instance, row.Attempt, w.Key)})
		}
	}
	return out
}

// waitingFor says what a parked run waits for, in words.
func waitingFor(ws []journal.Waiting) string {
	out := ""
	for i, w := range ws {
		var s string
		switch {
		case w.Signal != "":
			s = "signal " + w.Signal
		case w.Child != "":
			s = "child " + w.Child
		case w.Try > 0:
			s = fmt.Sprintf("retry %d of %d at %s", w.Try, w.Tries, w.Until.Format(time.RFC3339))
		case !w.Until.IsZero():
			s = "sleep until " + w.Until.Format(time.RFC3339)
		default:
			s = string(w.Kind) + " " + w.Key
		}
		if i > 0 {
			out += ", "
		}
		out += s
	}
	return out
}
