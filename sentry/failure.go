package sentry

import (
	"reflect"
	"regexp"
	"sort"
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
	// Code is the error's codes, sorted and joined with "+"; "" when none. A
	// try's are the ones its record was saved under. A run's are the saved
	// codes its chain holds (a failed call's), and those the table given to
	// WithErrors finds in it, an error the flow returned itself included.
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
// codes. Nothing is read from its text, which the flow may have written.
//
// The chain is read once, into a fixed tree of at most maxChain distinct
// errors; a longer one, one that wraps itself, or one whose methods panic is
// not read further. whole is false then: no key, no code, and the error is
// never sent as it is. Everything after the read looks at the fixed tree, so
// an Unwrap that answers differently the second time changes nothing. The
// first well-formed key found, depth first, is the call's.
//
// The codes are the saved ones the chain holds, kept as saved: a CallError's
// Code, and SavedCode() of an error that offers it (the rebuilt form, once
// the core does). The table (WithErrors) adds what it finds over the fixed
// tree, the codes of an error the flow returned itself; it is all there is
// for a rebuilt error without SavedCode, which loses a code saved for an
// error type whose JSON does not decode back.
func (c *config) runError(err error) (key, code string, whole bool) {
	defer func() {
		if recover() != nil {
			key, code, whole = "", "", false
		}
	}()
	root, ok := readChain(err)
	if !ok {
		return "", "", false
	}
	codes := map[string]bool{}
	saved := func(code string) {
		for _, c := range strings.Split(code, "+") {
			if c != "" {
				codes[c] = true
			}
		}
	}
	root.each(func(e error) {
		k := ""
		switch v := e.(type) {
		case *workflow.CallError:
			k = v.Call
			saved(v.Code)
		case callKeyer:
			k = v.CallKey()
		}
		if v, ok := e.(savedCoder); ok {
			saved(v.SavedCode())
		}
		if key == "" && callKey.MatchString(k) {
			key = k
		}
	})
	saved(c.codes.Code(root))
	out := make([]string, 0, len(codes))
	for c := range codes {
		out = append(out, c)
	}
	sort.Strings(out)
	return key, strings.Join(out, "+"), true
}

// savedCoder is an error that holds the codes it was saved under, as a run
// error rebuilt from the journal may.
type savedCoder interface{ SavedCode() string }

// callKey is the form of a call's key as the core makes it: an id of the
// core's letters, digits and "._-:@+=", at most 128 of them, then "#" and
// the position. A CallError the flow built itself with any other Call is
// taken as naming no call.
var callKey = regexp.MustCompile(`^[a-zA-Z0-9._\-:@+=]{1,128}#[0-9]{1,9}$`)

// maxChain bounds how many distinct errors of one chain this package reads.
const maxChain = 64

// node is one error of a chain as it was read: Unwrap gives the children read
// then, so errors.Is and errors.As over a node see the same finite tree
// whatever the live errors would answer now. Is and As ask the error's own
// methods, then compare and assign the error itself, as errors.Is and
// errors.As do; an Is or As method of the app's that never returns is not
// bounded.
type node struct {
	err  error
	kids []error // of *node
}

func (n *node) Error() string   { return n.err.Error() }
func (n *node) Unwrap() []error { return n.kids }

func (n *node) Is(target error) bool {
	if t := reflect.TypeOf(n.err); t.Comparable() && reflect.TypeOf(target) == t && n.err == target {
		return true
	}
	if i, ok := n.err.(interface{ Is(error) bool }); ok {
		return i.Is(target)
	}
	return false
}

func (n *node) As(target any) bool {
	if v := reflect.ValueOf(target); v.Kind() == reflect.Pointer && !v.IsNil() && reflect.TypeOf(n.err).AssignableTo(v.Type().Elem()) {
		v.Elem().Set(reflect.ValueOf(n.err))
		return true
	}
	if a, ok := n.err.(interface{ As(any) bool }); ok {
		return a.As(target)
	}
	return false
}

// each calls fn on every error of the tree once, depth first.
func (n *node) each(fn func(error)) {
	seen := map[*node]bool{}
	var visit func(*node)
	visit = func(n *node) {
		if seen[n] {
			return
		}
		seen[n] = true
		fn(n.err)
		for _, k := range n.kids {
			visit(k.(*node))
		}
	}
	visit(n)
}

// readChain reads err and every error it wraps into a fixed tree, each
// distinct error once (nils skipped, an error shared by two branches read
// once). It reports false when the chain holds more than maxChain distinct
// errors or an error wraps one of its own ancestors.
func readChain(err error) (*node, bool) {
	read := map[error]*node{} // the comparable errors read so far
	onPath := map[error]bool{}
	count := 0
	var visit func(e error) (*node, bool)
	visit = func(e error) (*node, bool) {
		comparable := reflect.TypeOf(e).Comparable()
		if comparable {
			if onPath[e] {
				return nil, false // wraps its own ancestor
			}
			if n := read[e]; n != nil {
				return n, true
			}
		}
		if count++; count > maxChain {
			return nil, false
		}
		n := &node{err: e}
		if comparable {
			read[e], onPath[e] = n, true
			defer delete(onPath, e)
		}
		var kids []error
		switch u := e.(type) {
		case interface{ Unwrap() error }:
			kids = []error{u.Unwrap()}
		case interface{ Unwrap() []error }:
			kids = u.Unwrap()
		}
		for _, k := range kids {
			if k == nil {
				continue
			}
			kn, ok := visit(k)
			if !ok {
				return nil, false
			}
			n.kids = append(n.kids, kn)
		}
		return n, true
	}
	if err == nil {
		return nil, false
	}
	return visit(err)
}

// callID is the id part of a call's key: "build" of "build#0".
func callID(key string) string {
	id, _, _ := strings.Cut(key, "#")
	return id
}
