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
	// Type is a run error's kind: TypeCall when the failed call's key is
	// known, TypeError otherwise. "" for a try.
	Type string
	// Err is the error as it is sent. A try's is the journal's saved text,
	// the action's own error text as it was saved: a sealing codec takes the
	// library's decode text out of it, never what the action wrote, so an
	// action that writes its input into its error sends that input on its
	// try events. A run's error is sent as the failed call's key and its
	// kind only, never its text, unless WithErrorText is set: the
	// text may be the flow's own, a child flow's or an action's, and quote
	// the input.
	Err error
	At  time.Time // a try: when it failed, by the host's clock; zero for a run
}

// savedError is an error as the journal saved it: its text may be sent.
type savedError struct{ msg string }

func (e *savedError) Error() string { return e.msg }

// withheld stands for a run's error whose text is not sent: it names the
// failed call's key, when known, and nothing else.
type withheld struct{ key string }

func (e *withheld) Error() string {
	if e.key != "" {
		return e.key + ": the call failed; its text is not sent (see WithErrorText)"
	}
	return "workflow: the run failed; its text is not sent (see WithErrorText)"
}

// Kinds of a run's error in Failure.Type. Nothing else is said of its type:
// the engine may hand the error over rebuilt from the journal, which keeps
// no Go type, and both forms must make the same event.
const (
	TypeCall  = "*workflow.CallError" // a failed call's error, its key known
	TypeError = "error"               // any other
)

// callKeyer is an error that names the failed call it stands for, as a run
// error rebuilt from the journal may.
type callKeyer interface{ CallKey() string }

// failureOf is what o reports, or false when it reports nothing under these
// options.
func (c *config) failureOf(o workflow.Observed) (Failure, bool) {
	f := Failure{Run: o.Run, Flow: o.Flow, Version: o.Version, Instance: o.Instance}
	switch {
	case o.Status == workflow.StatusFailed || o.Status == workflow.StatusChanged && c.changed:
		f.What, f.Status = WhatRun, string(o.Status)
		if o.Err == nil {
			f.Type, f.Err = TypeError, &savedError{msg: "workflow: the run ended " + string(o.Status) + " with no error"}
			return f, true
		}
		key, code, whole := c.runError(o.Err)
		f.Code, f.Type = code, TypeError
		if key != "" {
			f.Type = TypeCall
		}
		f.Call = callID(key)
		f.Err = &withheld{key: key}
		if c.errorText && whole {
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

// runError reads a run's error for the facts both of its forms carry: the
// failed call's key, from a *workflow.CallError (the live form) or a
// CallKey method (the rebuilt form, when the core offers one), and its
// codes, read the same way for both forms, through the table. Nothing is read
// from its text, which the flow may have written. The whole chain is walked
// first, up to maxChain errors; a longer one (one that wraps itself, or
// makes a new error on every Unwrap) is not read further, nor are its codes,
// and a panic in the error's methods stops the reading too. whole is false
// then, and the error is never sent as it is. The first well-formed key
// found, depth first, is the call's.
func (c *config) runError(err error) (key, code string, whole bool) {
	defer func() {
		if recover() != nil {
			key, code, whole = "", "", false
		}
	}()
	if !walk(err, func(e error) {
		if key != "" {
			return
		}
		switch v := e.(type) {
		case *workflow.CallError:
			key = v.Call
		case callKeyer:
			key = v.CallKey()
		}
		if !callKey.MatchString(key) {
			key = ""
		}
	}) {
		return "", "", false
	}
	return key, c.codes.Code(err), true
}

// callKey is the form of a call's key as the core makes it: an id of the
// core's letters, digits and "._-:@+=", at most 128 of them, then "#" and
// the position. A CallError the flow built itself with any other Call is
// taken as naming no call.
var callKey = regexp.MustCompile(`^[a-zA-Z0-9._\-:@+=]{1,128}#[0-9]{1,9}$`)

// maxChain bounds how many errors of one chain this package reads.
const maxChain = 64

// walk calls fn on err and every error it wraps, depth first. It returns
// false, having stopped, when the chain holds more than maxChain errors,
// which a chain that wraps itself does.
func walk(err error, fn func(error)) bool {
	stack := []error{err}
	for n := 0; len(stack) > 0; n++ {
		if n == maxChain {
			return false
		}
		e := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if e == nil {
			continue
		}
		fn(e)
		switch u := e.(type) {
		case interface{ Unwrap() error }:
			stack = append(stack, u.Unwrap())
		case interface{ Unwrap() []error }:
			errs := u.Unwrap()
			for i := len(errs) - 1; i >= 0; i-- {
				stack = append(stack, errs[i])
			}
		}
	}
	return true
}

// callID is the id part of a call's key: "build" of "build#0".
func callID(key string) string {
	id, _, _ := strings.Cut(key, "#")
	return id
}
