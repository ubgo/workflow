package sentry

import (
	"regexp"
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
	What     What           // a run or a try
	Run      workflow.RunID // the run's id, also for a try
	Flow     string         // the flow's name
	Version  int            // the version of the flow that the run has
	Instance string         // the run's instance; "" when the host does not say
	// Generation is the run's, from 1: one more after each ContinueAsNew. 0
	// when the host does not say.
	Generation int
	// Attempt is the run's, from 1. 0 when the host does not say.
	Attempt int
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
	// Code is the error's codes, sorted and joined with "+"; "" when none. A
	// try's are the ones its record was saved under; a run's are the host's
	// (Observed.Code), the codes of the host's table the error matches.
	Code string
	// Type is a run error's kind: TypeCall when a failed call ended the run
	// and its key (Observed.Call) is in the core's form
	// (Observed.FromCall), TypeError otherwise. "" for a try.
	Type string
	// Err is the error as it is sent: never its text unless WithErrorText
	// is set, since the text may be the flow's own, a child flow's or an
	// action's, and quote the input. A run's is sent as the failed call's
	// key and its kind only, a try's as its call's id. With WithErrorText a
	// try's is the journal's saved text, the action's own error text as it
	// was saved: a sealing codec takes the library's decode text out of it,
	// never what the action wrote.
	Err error
	At  time.Time // a try: when it failed, by the host's clock; zero for a run
}

// savedError is an error as the journal saved it: its text may be sent.
type savedError struct{ msg string }

func (e *savedError) Error() string { return e.msg }

// withheld stands for an error whose text is not sent: it names the failed
// call's key, when known, and nothing else. A try's names its call's id.
type withheld struct {
	key, status string
	try         bool
}

func (e *withheld) Error() string {
	const tail = "; its text is not sent (see WithErrorText)"
	what := "the run stopped " + e.status
	switch {
	case e.try:
		what = "the try failed"
	case e.status == string(workflow.StatusFailed):
		what = "the run failed"
		if e.key != "" {
			what = "the call failed"
		}
	}
	if e.key != "" {
		return e.key + ": " + what + tail
	}
	return "workflow: " + what + tail
}

// Kinds of a run's error in Failure.Type. Nothing else is said of its type:
// the host hands the error over rebuilt from what the journal saved, which
// keeps no Go type.
const (
	TypeCall  = "*workflow.CallError" // a failed call ended the run
	TypeError = "error"               // the flow's own error or a panic did
)

// failureOf is what o reports, or false when it reports nothing under these
// options.
func (c *config) failureOf(o workflow.Observed) (Failure, bool) {
	if o.Left != "" && o.Left != journal.PassSettled {
		return Failure{}, false // a pass that ended without writing an end: no failure
	}
	f := Failure{Run: o.Run, Flow: o.Flow, Version: o.Version, Instance: o.Instance, Generation: o.Generation, Attempt: o.Attempt}
	switch {
	case o.Status == workflow.StatusFailed || o.Status == workflow.StatusChanged && c.changed:
		f.What, f.Status = WhatRun, string(o.Status)
		if o.Err == nil {
			f.Type, f.Err = TypeError, &savedError{msg: "workflow: the run ended " + string(o.Status) + " with no error"}
			return f, true
		}
		key := o.Call
		if !callKey.MatchString(key) {
			key = "" // not a key the core made: it may quote anything
		}
		f.Code, f.Type, f.Call = o.Code, TypeError, callID(key)
		if key != "" {
			f.Type = TypeCall // a key not in the core's form says nothing of who ended the run
		}
		f.Err = &withheld{key: key, status: f.Status}
		if c.errorText {
			f.Err = o.Err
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
	f.Err = &withheld{key: r.ID, status: f.Status, try: true}
	if c.errorText {
		f.Err = &savedError{msg: r.Err.Msg}
	}
	switch n := len(r.TryErrs); {
	case r.Status == journal.StatusFailed && !r.Ended.IsZero():
		f.At = r.Ended // a failure after the try, a result that would not encode or a snooze past its limit, adds no TryErrs entry
	case n > 0:
		f.At = r.TryErrs[n-1].At
	}
	return f, true
}

// callKey is the form of a call's key as the core makes it: an id of the
// core's letters, digits and "._-:@+=", at most 128 of them, then "#" and
// the position. The hosts fill Observed.Call only with a key the core made,
// but it is a plain field any caller of the observer can fill, so any other
// form is taken as naming no call: it is neither tagged nor sent.
var callKey = regexp.MustCompile(`^[a-zA-Z0-9._\-:@+=]{1,128}#[0-9]{1,9}$`)

// callID is the id part of a call's key: "build" of "build#0".
func callID(key string) string {
	id, _, _ := strings.Cut(key, "#")
	return id
}
