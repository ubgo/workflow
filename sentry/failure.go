package sentry

import (
	"errors"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// What is what a Failure reports.
type What string

const (
	WhatRun What = "run" // a run stopped failed or changed
	WhatTry What = "try" // a try of a Do or a Run failed
)

// Failure is one thing this package reports, as the options and WithEvent
// see it. It holds no input, output or payload.
type Failure struct {
	What     What
	Run      workflow.RunID
	Flow     string
	Version  int
	Instance string
	// Status is a run's status (failed, changed) or a try's record status
	// (retry: another try comes; failed: it was the call's last).
	Status string
	// Call is the call's id ("charge"); for a run, the call its error names,
	// if any. An id built from data ("fetch-"+orderID) makes it high
	// cardinality, so the default fingerprint leaves it out.
	Call   string
	Kind   string // a try: the call's kind, "do" or "run"
	Action string // a Do's action name
	Try    int    // a try: which one, from 1
	// Code is the error's codes, joined with "+"; "" when none. A run's
	// error has codes only when it is a failed call's: an error the flow
	// returns itself reaches the observer without its code.
	Code string
	Err  error
	At   time.Time // a try: when it failed, by the host's clock; zero for a run
}

// savedError is a try's error as the journal saved it.
type savedError struct{ msg string }

func (e *savedError) Error() string { return e.msg }

// failureOf is what o reports, or false when it reports nothing under these
// options.
func (c *config) failureOf(o workflow.Observed) (Failure, bool) {
	f := Failure{Run: o.Run, Flow: o.Flow, Version: o.Version, Instance: o.Instance}
	switch {
	case o.Status == workflow.StatusFailed || o.Status == workflow.StatusChanged && c.changed:
		f.What, f.Status, f.Err = WhatRun, string(o.Status), o.Err
		if f.Err == nil {
			f.Err = errors.New("workflow: run " + string(o.Run) + " " + string(o.Status))
		}
		var ce *workflow.CallError
		if errors.As(f.Err, &ce) {
			f.Call, f.Code = callID(ce.Call), ce.Code
		}
		return f, true
	case o.Status != "" || !c.tries:
		return Failure{}, false
	}
	r := o.Record
	tried := r.Kind == journal.KindDo || r.Kind == journal.KindRun
	if !tried || r.Err == nil || r.Status != journal.StatusRetry && r.Status != journal.StatusFailed {
		return Failure{}, false
	}
	f.What, f.Status, f.Call, f.Kind, f.Action, f.Try, f.Code = WhatTry, string(r.Status), r.ID, string(r.Kind), r.Action, r.Tries, r.Err.Code
	f.Err = &savedError{msg: r.Err.Msg}
	switch n := len(r.TryErrs); {
	case r.Status == journal.StatusFailed && !r.Ended.IsZero():
		f.At = r.Ended // a failure after the try, a result that would not encode, adds no TryErrs entry
	case n > 0:
		f.At = r.TryErrs[n-1].At
	}
	return f, true
}

// callID is the id part of a call's key: "build" of "build#0".
func callID(key string) string {
	id, _, _ := strings.Cut(key, "#")
	return id
}
