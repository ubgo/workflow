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
	// try's are the ones its record was saved under. A run's are those the
	// table given to WithErrors finds in its chain, an error the flow
	// returned itself included, and the saved codes the chain holds (a failed
	// call's) that the table knows; an unknown saved code is dropped.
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
// The chain is read once, into a fixed list of at most maxChain distinct
// errors; a longer one, one that wraps itself, or one whose methods panic is
// not read further. whole is false then: no key, no code, and the error is
// never sent as it is. Everything after the read looks at the fixed list, so
// an Unwrap that answers differently the second time changes nothing. The
// first well-formed key found, depth first, is the call's.
//
// The codes are what the table (WithErrors, or the built-in codes without
// it) finds over the fixed list, each error asked once, and the saved codes
// the chain holds (a CallError's Code, SavedCode() of an error that offers
// it) that the table knows. A saved code is a string any error can hold, so
// one the table does not know is dropped, whatever its shape: it may be the
// input ("pay/"+card). The saved ones keep a code the lookup loses, that of
// an error type whose JSON does not decode back.
func (c *config) runError(err error) (key, code string, whole bool) {
	defer func() {
		if recover() != nil {
			key, code, whole = "", "", false
		}
	}()
	errs, ok := readChain(err)
	if !ok {
		return "", "", false
	}
	codes := map[string]bool{}
	var known map[string]bool // read once, when a saved code needs it
	saved := func(code string) {
		for _, part := range strings.Split(code, "+") {
			if part == "" || codes[part] {
				continue
			}
			if known == nil {
				known = knownCodes(c.codes)
			}
			if known[part] {
				codes[part] = true
			}
		}
	}
	for _, e := range errs {
		k := ""
		switch v := e.(type) {
		case *workflow.CallError:
			k = v.Call
		case callKeyer:
			k = v.CallKey()
		}
		if key == "" && callKey.MatchString(k) {
			key = k
		}
	}
	for _, c := range strings.Split(c.codes.Code(&flat{errs: errs}), "+") {
		if c != "" {
			codes[c] = true
		}
	}
	for _, e := range errs {
		if v, ok := e.(*workflow.CallError); ok {
			saved(v.Code)
		}
		if v, ok := e.(savedCoder); ok {
			saved(v.SavedCode())
		}
	}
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

// knownCodes is every code t stands for, the built-in ones included, read
// through its Code: an error that is every sentinel gets all the sentinel
// codes at once, and the registered types are found one a call, since Code
// keeps the first type an error is. A type that the asking error itself is
// (an interface type it implements) hides the types sorted after it, whose
// saved codes are then dropped. A panic stops the reading with what it has.
func knownCodes(t *workflow.ErrorCodes) (known map[string]bool) {
	known = map[string]bool{}
	defer func() { _ = recover() }()
	p := &everyCode{tried: map[reflect.Type]bool{}}
	for range maxTypes {
		p.fresh = false
		for _, c := range strings.Split(t.Code(p), "+") {
			if c != "" {
				known[c] = true
			}
		}
		if !p.fresh {
			break
		}
	}
	return known
}

// maxTypes bounds how many Code calls knownCodes makes.
const maxTypes = 1024

// everyCode is an error that is every sentinel, and the first registered
// type knownCodes has not asked about yet.
type everyCode struct {
	tried map[reflect.Type]bool
	fresh bool // a new type was asked about in this call
}

func (*everyCode) Error() string { return "workflow: every code" }
func (*everyCode) Is(error) bool { return true }
func (p *everyCode) As(target any) bool {
	t := reflect.TypeOf(target)
	if t == nil || t.Kind() != reflect.Pointer || p.tried[t] {
		return false
	}
	p.tried[t], p.fresh = true, true
	return true // the target keeps its zero value
}

// callKey is the form of a call's key as the core makes it: an id of the
// core's letters, digits and "._-:@+=", at most 128 of them, then "#" and
// the position. A CallError the flow built itself with any other Call is
// taken as naming no call.
var callKey = regexp.MustCompile(`^[a-zA-Z0-9._\-:@+=]{1,128}#[0-9]{1,9}$`)

// maxChain bounds how many distinct errors of one chain this package reads.
const maxChain = 64

// flat is a chain as it was read, each distinct error once, for the table's
// lookup: it wraps nothing, and its Is and As ask each error once, so a
// chain that shares errors is not walked once per path to them, and an
// Unwrap that answers differently now changes nothing. Each error is
// compared and assigned as errors.Is and errors.As do, then asked through
// its own Is or As; an app's Is or As that never returns is not bounded.
type flat struct{ errs []error }

func (f *flat) Error() string { return "workflow: a run's error" }

func (f *flat) Is(target error) bool {
	for _, e := range f.errs {
		if same(e, target) {
			return true
		}
		if i, ok := e.(interface{ Is(error) bool }); ok && i.Is(target) {
			return true
		}
	}
	return false
}

func (f *flat) As(target any) bool {
	v := reflect.ValueOf(target)
	if v.Kind() != reflect.Pointer || v.IsNil() {
		return false
	}
	for _, e := range f.errs {
		if reflect.TypeOf(e).AssignableTo(v.Type().Elem()) {
			v.Elem().Set(reflect.ValueOf(e))
			return true
		}
		if a, ok := e.(interface{ As(any) bool }); ok && a.As(target) {
			return true
		}
	}
	return false
}

// same reports e == target, as errors.Is compares, without the panic of
// comparing a comparable type that holds an uncomparable value.
func same(e, target error) (eq bool) {
	defer func() {
		if recover() != nil {
			eq = false
		}
	}()
	t := reflect.TypeOf(e)
	return t.Comparable() && reflect.TypeOf(target) == t && e == target
}

// ident is an error's identity when its value is a reference (a pointer, a
// map, a channel, a func): the type and the address.
type ident struct {
	t reflect.Type
	p uintptr
}

// keyOf is what tells e apart from the errors read before it: its identity
// when it is a reference, else the value itself when it can be a map key.
// A comparable type that holds an uncomparable value (a struct with an
// interface field holding a slice) cannot; such an error has no key and is
// read each time it is met, and counted, so a chain that makes new ones
// without end is still bounded.
func keyOf(e error) (key any, ok bool) {
	switch v := reflect.ValueOf(e); v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return ident{t: v.Type(), p: v.Pointer()}, true
	}
	if !reflect.TypeOf(e).Comparable() {
		return nil, false
	}
	defer func() {
		if recover() != nil {
			key, ok = nil, false
		}
	}()
	_ = map[any]bool{e: true} // panics on an uncomparable value inside
	return e, true
}

// readChain reads err and every error it wraps, depth first, into a list of
// each distinct error once (nils skipped, an error shared by two branches
// read once). It reports false when the chain holds more than maxChain
// errors or an error wraps one of its own ancestors.
func readChain(err error) ([]error, bool) {
	read := map[any]bool{} // the errors with a key read so far
	onPath := map[any]bool{}
	var out []error
	var visit func(e error) bool
	visit = func(e error) bool {
		id, has := keyOf(e)
		if has {
			if onPath[id] {
				return false // wraps its own ancestor
			}
			if read[id] {
				return true
			}
		}
		if len(out) >= maxChain {
			return false
		}
		out = append(out, e)
		if has {
			read[id], onPath[id] = true, true
			defer delete(onPath, id)
		}
		var kids []error
		switch u := e.(type) {
		case interface{ Unwrap() error }:
			kids = []error{u.Unwrap()}
		case interface{ Unwrap() []error }:
			kids = u.Unwrap()
		}
		for _, k := range kids {
			if k != nil && !visit(k) {
				return false
			}
		}
		return true
	}
	if err == nil {
		return nil, false
	}
	if !visit(err) {
		return nil, false
	}
	return out, true
}

// callID is the id part of a call's key: "build" of "build#0".
func callID(key string) string {
	id, _, _ := strings.Cut(key, "#")
	return id
}
