package workflow

import (
	"fmt"
	"time"

	"github.com/ubgo/workflow/journal"
)

// RunID names one run.
type RunID = journal.RunID

// RunStatus is where a run is. It is a typed string, so a misspelt status
// does not compile, and a call's status never compiles in its place.
type RunStatus = journal.RunStatus

// The statuses of a run. A failed or changed run has not ended: an operator
// can resume it, reset it or cancel it.
const (
	StatusQueued    = journal.RunQueued
	StatusRunning   = journal.RunRunning
	StatusWaiting   = journal.RunWaiting
	StatusDone      = journal.RunDone
	StatusFailed    = journal.RunFailed
	StatusChanged   = journal.RunChanged
	StatusCancelled = journal.RunCancelled
)

// RunRef addresses a run by id, or by flow name and key.
type RunRef struct {
	Flow string `json:"flow,omitempty"`
	ID   RunID  `json:"id,omitempty"`
	Key  string `json:"key,omitempty"`
}

// String is the run's id, or its flow and key.
func (r RunRef) String() string {
	switch {
	case r.ID != "":
		return string(r.ID)
	case r.Key != "":
		return r.Flow + " " + r.Key
	}
	return "(no run)"
}

// RunInfo describes a run. Info fills only the fields marked body, which are
// fixed within a generation; Handle.Info fills them all.
type RunInfo struct {
	Ref        RunRef            // body
	Flow       string            // body
	Version    int               // body: the version the current generation started on
	Tick       time.Time         // body: the schedule tick that started it, in UTC; zero when no schedule did
	Labels     map[string]string // body
	Generation int               // body: 1 as created, one more at each ContinueAsNew
	PrevPin    int               // body: the pin of the generation before; 0 in generation 1
	Instance   string            // the current generation's instance id, the base of its keys
	Attempt    int               // 1 as created, one more at each reset
	Attempts   []RunAttempt      // the attempts a reset ended, oldest first
	Pin        int               // the version the run is pinned to
	Status     RunStatus
	WaitingFor string    // "signal approval", "retry 3 of 5 at 10:42", "child ...", "a slot of limit account:7"
	NextAt     time.Time // its next due time
	Kept       int       // signals kept and not taken
	Records    int       // saved records of the current attempt
	Progress   []byte    // the last value the body published with Progress
	ChangedAt  string    // a changed run: the first difference
	Created    time.Time
	Ended      time.Time
}

// RunAttempt is an attempt that a reset ended.
type RunAttempt struct {
	N      int
	From   string    // the reset point that ended it: "charge#0", "~start", "~body"
	Status RunStatus // the run's status when it was reset
	Ended  time.Time
}

// RunError is what Result and RunInline return for a run that did not end
// done.
type RunError struct {
	Ref    RunRef
	Status RunStatus // failed, changed, cancelled, or waiting (RunInline only)
	// Resumable is true for a failed or changed run: it has not ended, and waits
	// for an operator to resume or reset it. A waiting run (RunInline only) has
	// not ended either, but needs no operator: run it again.
	Resumable bool
	// Err is the flow's error with its codes. A cancelled run's matches
	// ErrCancelled, and ErrTimeout too when its whole-run Timeout ended it.
	Err error
	// Call is the key of the failed call that ended the run ("charge#0"), ""
	// when the flow's own error or a panic did; Code is Err's codes, joined
	// with "+". Both are read from the saved error, never from its text.
	Call string
	Code string
}

// FromCall reports whether a failed call ended the run.
func (e *RunError) FromCall() bool { return e.Call != "" }

// Error is the flow's own error text.
func (e *RunError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("workflow: run %s %s", e.Ref, e.Status)
	}
	return e.Err.Error()
}

// Unwrap returns the flow's error.
func (e *RunError) Unwrap() error { return e.Err }

// Waiting is what a parked run waits for, as RunInline's Answers sees it.
type Waiting struct {
	Run    RunRef
	Key    string    // the wait's key, "approval#0"
	Signal string    // the signal it waits for
	Event  string    // the latest Event's message: what to show a person
	Until  time.Time // its deadline; zero: none
}
