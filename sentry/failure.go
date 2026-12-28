package sentry

import (
	"errors"
	"reflect"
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
	// Type is the Go type of the error the run ended with: a failed call's
	// is "*workflow.CallError"; otherwise the innermost error's, or "" when
	// the host hands over the error rebuilt from the journal, which keeps no
	// Go type. "" for a try, whose error the journal keeps as text only.
	Type string
	// Err is the error as it is sent. A try's is the journal's saved text,
	// the action's own error text as it was saved: a sealing codec takes the
	// library's decode text out of it, never what the action wrote, so an
	// action that writes its input into its error sends that input on its
	// try events. A run's error is sent as the failed call's key and the
	// error's type only, never its text, unless WithErrorText is set: the
	// text may be the flow's own, a child flow's or an action's, and quote
	// the input.
	Err error
	At  time.Time // a try: when it failed, by the host's clock; zero for a run
}

// savedError is an error as the journal saved it: its text may be sent.
type savedError struct{ msg string }

func (e *savedError) Error() string { return e.msg }

// withheld stands for a run's error whose text is not sent: it names the
// failed call's key and the error's type, when known, and nothing else.
type withheld struct{ key, typ string }

func (e *withheld) Error() string {
	what := "the run failed"
	if e.typ != "" && e.key == "" {
		what = "the run failed with a " + e.typ + " error"
	}
	if e.key != "" {
		return e.key + ": " + what + "; its text is not sent (see WithErrorText)"
	}
	return "workflow: " + what + "; its text is not sent (see WithErrorText)"
}

// failureOf is what o reports, or false when it reports nothing under these
// options.
func (c *config) failureOf(o workflow.Observed) (Failure, bool) {
	f := Failure{Run: o.Run, Flow: o.Flow, Version: o.Version, Instance: o.Instance}
	switch {
	case o.Status == workflow.StatusFailed || o.Status == workflow.StatusChanged && c.changed:
		f.What, f.Status = WhatRun, string(o.Status)
		if o.Err == nil {
			f.Err = &savedError{msg: "workflow: the run ended " + string(o.Status) + " with no error"}
			return f, true
		}
		key := ""
		var ce *workflow.CallError
		switch {
		case errors.As(o.Err, &ce):
			// The live error, as RunInline hands it over: the call's key and
			// codes, never its message, which may be a child's or an
			// action's text.
			key, f.Code, f.Type = ce.Call, ce.Code, typeName(ce)
		case rebuilt(o.Err):
			// The error rebuilt from the journal, as the engine hands it
			// over: no Go type, its codes read back through the table, and
			// the failed call's key in front of the saved text.
			if m := firstKey.FindStringSubmatch(o.Err.Error()); m != nil {
				key, f.Type = m[1], callErrorType
			}
			f.Code = c.codes.Code(o.Err)
		default:
			f.Type, _ = innermost(o.Err)
			f.Code = c.codes.Code(o.Err)
		}
		f.Call = callID(key)
		f.Err = &withheld{key: key, typ: f.Type}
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
	f.Err = &savedError{msg: r.Err.Msg}
	switch n := len(r.TryErrs); {
	case r.Status == journal.StatusFailed && !r.Ended.IsZero():
		f.At = r.Ended // a failure after the try, a result that would not encode, adds no TryErrs entry
	case n > 0:
		f.At = r.TryErrs[n-1].At
	}
	return f, true
}

// callErrorType is the type a failed call's error has in Failure.Type, live or
// rebuilt.
const callErrorType = "*workflow.CallError"

// rebuilt reports whether err is a run's error rebuilt from the journal, the
// form a host hands an Observer once it no longer passes the live error on.
// The type is the root package's unexported saved error; a test that runs
// the engine's Result through the observer fails if it is renamed.
func rebuilt(err error) bool {
	t := reflect.TypeOf(err)
	return t.Kind() == reflect.Pointer && t.Elem().PkgPath() == "github.com/ubgo/workflow" && t.Elem().Name() == "savedError"
}

// firstKey is the failed call's key in front of a saved run error:
// "pay#2" of "pay#2: charge#0: declined".
var firstKey = regexp.MustCompile(`^(\S+#[0-9]+): `)

// callID is the id part of a call's key: "build" of "build#0".
func callID(key string) string {
	id, _, _ := strings.Cut(key, "#")
	return id
}
