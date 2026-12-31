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
	ID          workflow.RunID     `json:"id"`
	Flow        string             `json:"flow"`
	Key         string             `json:"key,omitempty"`
	Status      workflow.RunStatus `json:"status"`
	Pin         int                `json:"pin"`     // the version whose body runs it
	Version     int                `json:"version"` // the version its current generation started on
	Generation  int                `json:"generation"`
	Attempt     int                `json:"attempt"`
	Queue       string             `json:"queue,omitempty"`
	Priority    int                `json:"priority,omitempty"`
	Labels      map[string]string  `json:"labels,omitempty"`
	Source      string             `json:"source,omitempty"`
	Dry         bool               `json:"dry,omitempty"`
	Tick        time.Time          `json:"tick,omitzero"`
	DueAt       time.Time          `json:"dueAt,omitzero"`
	Node        string             `json:"node,omitempty"`
	LeaseEnd    time.Time          `json:"leaseEnd,omitzero"`
	CancelAsked bool               `json:"cancelAsked,omitempty"`
	WaitingFor  string             `json:"waitingFor,omitempty"`
	Records     int                `json:"records"`
	Parent      workflow.RunID     `json:"parent,omitempty"`
	// ChangedBy is the child run that stopped this run as changed (the
	// engine's RunRow.ChangedBy); blank when the caller may not see it.
	ChangedBy workflow.RunID  `json:"changedBy,omitempty"`
	Error     *Error          `json:"error,omitempty"`
	Created   time.Time       `json:"created,omitzero"`
	Ended     time.Time       `json:"ended,omitzero"`
	Output    json.RawMessage `json:"output,omitempty"` // only WithPayloads
	Progress  json.RawMessage `json:"progress,omitempty"`
}

// Error is a saved error: its text and its codes.
type Error struct {
	Message string    `json:"message"`
	Code    string    `json:"code,omitempty"` // the codes, joined with "+"
	Try     int       `json:"try,omitempty"`
	At      time.Time `json:"at,omitzero"`
}

// Call is one saved record of a run: a call, a wait, a child, a kept signal.
type Call struct {
	Key    string         `json:"key"` // its position, "charge#0"
	ID     string         `json:"id"`
	Kind   journal.Kind   `json:"kind"`
	Action string         `json:"action,omitempty"`
	Status journal.Status `json:"status"`
	// Unknown: it failed, and its effect may have happened all the same: no
	// try got a definite answer, or one did that does not speak for an earlier
	// try (Unsure). A failed call without it is a plain no.
	Unknown bool `json:"unknown,omitempty"`
	// Unsure: an earlier try of a call that sends no key may have acted, so one
	// that is done may have acted twice.
	Unsure bool `json:"unsure,omitempty"`
	// Doubt says in words what Status leaves out, for a page to show beside it:
	// "may have happened", "may have happened twice", "an earlier try may have
	// acted". Empty: Status says it all.
	Doubt       string          `json:"doubt,omitempty"`
	NoEffect    bool            `json:"noEffect,omitempty"` // it changed nothing outside the run
	Attempt     int             `json:"attempt"`
	Child       string          `json:"child,omitempty"`
	Keyed       bool            `json:"keyed,omitempty"`
	ReadOnly    bool            `json:"readOnly,omitempty"`
	Detached    bool            `json:"detached,omitempty"`
	Compensates string          `json:"compensates,omitempty"`
	Tries       int             `json:"tries,omitempty"`
	Reclaims    int             `json:"reclaims,omitempty"`
	Snoozes     int             `json:"snoozes,omitempty"`
	Error       *Error          `json:"error,omitempty"`
	TryErrors   []Error         `json:"tryErrors,omitempty"`
	WakeAt      time.Time       `json:"wakeAt,omitzero"`
	Took        string          `json:"took,omitempty"`
	DeliveryID  string          `json:"deliveryId,omitempty"`
	At          time.Time       `json:"at,omitzero"`
	Started     time.Time       `json:"started,omitzero"`
	Ended       time.Time       `json:"ended,omitzero"`
	Input       json.RawMessage `json:"input,omitempty"`  // only WithPayloads
	Output      json.RawMessage `json:"output,omitempty"` // only WithPayloads
}

// Attempt is an attempt a reset ended.
type Attempt struct {
	N      int                `json:"n"`
	From   string             `json:"from"`
	Status workflow.RunStatus `json:"status"`
	Ended  time.Time          `json:"ended,omitzero"`
}

// Child is a child run a Call or Spawn started.
type Child struct {
	Run      workflow.RunID `json:"run"`
	Record   string         `json:"record"`
	Detached bool           `json:"detached,omitempty"`
}

// Past is what an ended attempt or generation left behind.
type Past struct {
	Attempt    int    `json:"attempt"`
	Generation int    `json:"generation"`
	Calls      []Call `json:"calls"` // the first DefaultLimit
	CallsTotal int    `json:"callsTotal"`
	Continued  bool   `json:"continued,omitempty"`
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
	BodyUnknown bool   `json:"bodyUnknown,omitempty"`
	Calls       []Call `json:"calls,omitempty"` // one page of the calls, see CallsFrom
	// CallsTotal is how many calls the run saved, CallsFrom the index of
	// the first one in Calls, CallsNext the From of the next page (0: none).
	CallsTotal int       `json:"callsTotal,omitempty"`
	CallsFrom  int       `json:"callsFrom,omitempty"`
	CallsNext  int       `json:"callsNext,omitempty"`
	Untaken    []string  `json:"untaken,omitempty"` // kept signals no wait took yet
	Attempts   []Attempt `json:"attempts,omitempty"`
	Children   []Child   `json:"children,omitempty"` // the first MaxLimit, and on the API only those the caller may see
	Past       []Past    `json:"past,omitempty"`     // the newest MaxPast
	Events     []Call    `json:"events,omitempty"`   // what the library wrote on the run's page, the newest DefaultLimit
	// ChildrenTotal, PastTotal and EventsTotal count them all.
	ChildrenTotal int             `json:"childrenTotal,omitempty"`
	PastTotal     int             `json:"pastTotal,omitempty"`
	EventsTotal   int             `json:"eventsTotal,omitempty"`
	Input         json.RawMessage `json:"input,omitempty"` // only WithPayloads
	Advice        *Advice         `json:"advice,omitempty"`
	Limit         *LimitWait      `json:"limit,omitempty"`      // a queued run that waits at a full limit
	CancelWait    *CancelWait     `json:"cancelWait,omitempty"` // a running run that was asked to cancel

	running []string // the keys of the calls in flight, in the order they were made

	undos []journal.Record // the compensations that are done, or may be, in the order they were made
	// failed is the key of the failed call a failed run's error came from ("":
	// its code returned an error of its own). failedLater: that call was made
	// after everything in undos, and all of those are done, so a reset from it
	// goes only forward.
	failed      string
	failedLater bool
}

// errorOf is a saved error as shown.
func errorOf(e *journal.SavedError) *Error {
	if e == nil {
		return nil
	}
	return &Error{Message: e.Msg, Code: e.Code, Try: e.Try, At: e.At}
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
