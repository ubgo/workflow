package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"

	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

var (
	// ErrChanged: the code no longer matches the run's saved history. The run
	// stops as changed and waits for an operator.
	ErrChanged = errors.New("workflow: the code no longer matches this run's history")
	// ErrMisuse: the contract was misused; the message says how.
	ErrMisuse = journal.ErrMisuse
	// ErrUnknownSignal: the flow does not list the signal in Accepts.
	ErrUnknownSignal = errors.New("workflow: the flow does not accept this signal")
	// ErrCancelled: the run was cancelled.
	ErrCancelled = errors.New("workflow: run cancelled")
	// ErrTimeout: a try, a wait, a child or the whole run ran out of time.
	ErrTimeout = errors.New("workflow: timed out")
	// ErrUnsaved: the work was done, and its result could not be saved. It may not
	// encode, the codec may refuse it, or it is too big. The effect stands, so do not
	// do the work again as if it had failed. Only after a refusal of the codec, which
	// may pass, does a Retry of the call try again first, like after any failed try: an
	// action that sends no key then does its work twice.
	ErrUnsaved = errors.New("workflow: the work was done and its result could not be saved")
	// ErrNoDryRun: a rehearsal reached work that cannot be rehearsed.
	ErrNoDryRun = errors.New("workflow: call cannot be dry-run")
	// ErrNotFound: there is no such run or record.
	ErrNotFound = journal.ErrNotFound
	// ErrRunEnded: the run was found and has ended; it does not match
	// ErrNotFound.
	ErrRunEnded = journal.ErrRunEnded
	// ErrPinned: the run was started by another version of the flow, which this
	// body does not serve: serve it with UpgradeFrom, or keep the old body.
	ErrPinned = journal.ErrPinned
	// ErrExists: a run with this key exists. Start returns it with that run's
	// handle.
	ErrExists = journal.ErrExists
	// ErrKeyConflict: the same key, or run id, with another input. It matches
	// ErrExists too, and the handle names the run that holds the key just after.
	ErrKeyConflict = journal.ErrKeyConflict
	// ErrSkipped: the limit is full, and it says SkipWhenFull.
	ErrSkipped = errors.New("workflow: not started, the limit is full")
	// ErrSecret: a value whose type has a WorkflowSecret method would be saved.
	ErrSecret = errors.New("workflow: a secret value would be saved")
	// ErrDecode: saved bytes do not decode into the type that reads them.
	ErrDecode = journal.ErrDecode
	// ErrWaiting: RunInline parked and nothing can wake it now. It comes in a
	// *RunError with the run's ref.
	ErrWaiting = errors.New("workflow: the run is waiting")
	// ErrUnsupported: the backend lacks what a start or an operation needs.
	ErrUnsupported = journal.ErrUnsupported
)

// The ways to misuse a Ctx, each with its own message.
var (
	errNoFlow     = fmt.Errorf("%w: a call with a nil Ctx", ErrMisuse)
	errPassEnded  = fmt.Errorf("%w: a Ctx was used after its pass ended (never keep a Ctx)", ErrMisuse)
	errNested     = fmt.Errorf("%w: a saved call inside another call of the same Ctx, or two goroutines sharing one Ctx (use the Ctx that workflow.Go gives)", ErrMisuse)
	errGoroutine  = fmt.Errorf("%w: a saved call from a goroutine the pass did not start (use workflow.Go and the Ctx it gives)", ErrMisuse)
	errOverridden = fmt.Errorf("%w: a wrapper of the flow's Ctx replaces its Done or Deadline (add values with workflow.WithValues)", ErrMisuse)
	errUndefined  = fmt.Errorf("%w: a Flow that was never defined (its zero value): make it with Define or Ref", ErrMisuse)
)

// The codes that are not an exported sentinel's.
const (
	codePermanent = "permanent"
	codeAbandoned = "abandoned" // the call was running at every one of MaxReclaims crashes, or was cut off and may not start again past Until
	codeSnooze    = "snooze"    // the try returned Snooze: no failure, it runs again later
)

// builtin are the bare codes every table has.
var builtin = map[string]error{
	codePermanent: errPermanent, "timeout": ErrTimeout, "exists": ErrExists, "keyconflict": ErrKeyConflict, "nodryrun": ErrNoDryRun, "unsaved": ErrUnsaved,
	"changed": ErrChanged, "misuse": ErrMisuse, "decode": ErrDecode, "secret": ErrSecret, "notfound": ErrNotFound, "cancelled": ErrCancelled,
	"runended": ErrRunEnded, "skipped": ErrSkipped, "unknownsignal": ErrUnknownSignal, "unsupported": ErrUnsupported, "waiting": ErrWaiting,
	"pinned": ErrPinned, codeAbandoned: errAbandoned, codeSnooze: errSnooze, journal.CodePartial: errPartial, journal.CodeUnsettled: journal.ErrUnsettled,
}

// ErrorCodes is a host's table of error codes: which errors a flow can still
// recognise after they went through the journal. It belongs to a host, never
// to the process, so two hosts' codes never meet.
type ErrorCodes struct {
	mu    sync.RWMutex
	codes map[string]error
	types map[string]reflect.Type
}

// NewErrorCodes returns a table with the built-in codes only.
func NewErrorCodes() *ErrorCodes { return &ErrorCodes{} }

// Register keeps a sentinel under a code, so errors.Is(err, sentinel) is true
// on every pass. A code names its package, "payments/declined"; a bare code,
// one with "+", a nil sentinel and a code already taken are refused with
// ErrMisuse.
func (t *ErrorCodes) Register(code string, sentinel error) error {
	if sentinel == nil {
		return fmt.Errorf("%w: error code %q for a nil error", ErrMisuse, code)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkFree(code); err != nil {
		return err
	}
	if t.codes == nil {
		t.codes = map[string]error{}
	}
	t.codes[code] = sentinel
	return nil
}

// checkFree checks a new code (t.mu held).
func (t *ErrorCodes) checkFree(code string) error {
	ns, name, ok := strings.Cut(code, "/")
	if !ok || ns == "" || name == "" || strings.Contains(code, "+") {
		return fmt.Errorf("%w: error code %q: want \"<namespace>/<name>\"", ErrMisuse, code)
	}
	if t.codes[code] != nil || t.types[code] != nil {
		return fmt.Errorf("%w: error code %q is already registered", ErrMisuse, code)
	}
	return nil
}

// MustRegister is Register for package set-up: it panics on a refusal and
// returns the table.
func (t *ErrorCodes) MustRegister(code string, sentinel error) *ErrorCodes {
	if err := t.Register(code, sentinel); err != nil {
		panic(err)
	}
	return t
}

// RegisterErrorType keeps errors of type E as JSON under a code, so errors.As
// finds them on every pass. What E does not encode is lost, and of a value that
// holds a secret (ErrSecret) only the code is kept.
func RegisterErrorType[E error](t *ErrorCodes, code string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.checkFree(code); err != nil {
		return err
	}
	if t.types == nil {
		t.types = map[string]reflect.Type{}
	}
	t.types[code] = reflect.TypeFor[E]()
	return nil
}

// Code is the code err is saved under: every one that matches, sorted and
// joined with "+", "" for none.
func (t *ErrorCodes) Code(err error) string {
	code, _ := t.encode(err)
	return code
}

// Codes lists every code the table reads back, sorted: the built-in ones and
// the registered sentinels and types.
func (t *ErrorCodes) Codes() []string {
	out := slices.Collect(maps.Keys(builtin))
	if t != nil {
		t.mu.RLock()
		out = slices.AppendSeq(slices.AppendSeq(out, maps.Keys(t.codes)), maps.Keys(t.types))
		t.mu.RUnlock()
	}
	slices.Sort(out)
	return out
}

// encode returns err's codes, and its JSON when its type is registered. It is
// the one path every form of an error takes: the code of every built-in,
// sentinel and type err matches, so a live error and the error rebuilt from its
// save carry the same codes.
func (t *ErrorCodes) encode(err error) (string, []byte) {
	var out []string
	var typed []byte
	add := func(code string) {
		if !slices.Contains(out, code) {
			out = append(out, code)
		}
	}
	match := func(m map[string]error) {
		for code, s := range m {
			if code != codePermanent && errors.Is(err, s) {
				add(code)
			}
		}
	}
	match(builtin)
	if IsPermanent(err) { // the mark alone does not say it: another error may stand beside it
		add(codePermanent)
	}
	if t != nil {
		// An error's own Is and As may ask this table again, so no lock is held
		// while they run.
		t.mu.RLock()
		codes, types := maps.Clone(t.codes), maps.Clone(t.types)
		t.mu.RUnlock()
		match(codes)
		valued := false // only the first type that matched, by code, may keep its value
		for _, code := range slices.Sorted(maps.Keys(types)) {
			v := reflect.New(types[code])
			if !errors.As(err, v.Interface()) {
				continue
			}
			add(code)
			if valued || refuseSecret(v.Interface()) != nil { // the value json writes below; a secret keeps its code only, and the next type may keep its value
				continue
			}
			if value, jerr := marshal(v.Interface()); jerr == nil {
				typed, _ = marshal(typedError{Code: code, Value: value})
				valued = true
			}
		}
		// A rebuilt error matches only the type whose value it kept; the other
		// types it was saved with come from the codes it carries.
		for _, code := range carriedCodes(err) {
			if types[code] != nil {
				add(code)
			}
		}
	}
	slices.Sort(out)
	return strings.Join(out, "+"), typed
}

// typedError is a registered type's value as it is saved: the code names the
// type, so the value is only ever decoded into that one.
type typedError struct {
	Code  string          `json:"code"`
	Value json.RawMessage `json:"value"`
}

// maxChain bounds the errors carriedCodes reads, so a chain that wraps itself
// ends.
const maxChain = 64

// carriedCodes are the saved codes the rebuilt errors in err's chain carry.
func carriedCodes(err error) []string {
	var out []string
	for _, e := range wrappedErrors(err) {
		if s, ok := e.(interface{ SavedCode() string }); ok && isOwnType(reflect.TypeOf(e)) {
			out = append(out, strings.Split(s.SavedCode(), "+")...)
		}
	}
	return out
}

// wrappedErrors is err and the errors it wraps, in the order errors.As reads them
// (depth first), at most maxChain of them.
func wrappedErrors(err error) []error {
	var out []error
	var walk func(e error)
	walk = func(e error) {
		if e == nil || len(out) == maxChain {
			return
		}
		out = append(out, e)
		switch u := e.(type) {
		case interface{ Unwrap() error }:
			walk(u.Unwrap())
		case interface{ Unwrap() []error }:
			for _, x := range u.Unwrap() {
				walk(x)
			}
		}
	}
	walk(err)
	return out
}

// callKey is the key of the first failed call in err's chain: a *CallError's,
// or the key a rebuilt error carries. Never read from the text: a flow's own
// error may read "invoice#4411: ...".
func callKey(err error) string {
	n := 0
	var walk func(e error) string
	walk = func(e error) string {
		if e == nil || n == maxChain {
			return ""
		}
		n++
		switch x := e.(type) {
		case *CallError:
			if x.call != "" {
				return x.call
			}
		case *savedError:
			if x.call != "" {
				return x.call
			}
		case *RunError: // another run's end: the keys inside it are that run's
			return ""
		}
		switch u := e.(type) {
		case interface{ Unwrap() error }:
			return walk(u.Unwrap())
		case interface{ Unwrap() []error }:
			for _, x := range u.Unwrap() {
				if k := walk(x); k != "" {
					return k
				}
			}
		}
		return ""
	}
	return walk(err)
}

// callAndCode is a failed run's call key and codes, read from its error: the one
// function RunError, Observed and every host use, so the live error and its
// rebuilt form give the same answers, through %w wraps and joins.
func callAndCode(t *ErrorCodes, err error) (call, code string) {
	if err == nil {
		return "", ""
	}
	return callKey(err), t.Code(err)
}

// runError is how a run ended, rebuilt from what was saved.
func runError(t *ErrorCodes, ref RunRef, status RunStatus, msg, code string, typed []byte, call string) *RunError {
	e := &RunError{Ref: ref, Status: status, Resumable: !status.Ended(), Err: endError(t, status, msg, code, typed, call)}
	e.Call, e.Code = callAndCode(t, e.Err)
	return e
}

var errAbandoned = errors.New("workflow: abandoned")

// errPartial is what an error matches that ends on a definite no while other work
// stands, or may: of a run whose last call was refused, or of a call whose earlier try
// acted.
var errPartial = errors.New("workflow: partly done")

// errSnooze is what every Snooze matches, so its saved form keeps the code.
var errSnooze = errors.New("workflow: snooze")

// savedIs reports whether a saved code stands for target in this table.
func (t *ErrorCodes) savedIs(code string, target error) bool {
	if code == "" || target == nil || target == errPermanent && !isSavedPermanent(code) {
		return false
	}
	for _, c := range strings.Split(code, "+") {
		s := builtin[c]
		if s == nil && t != nil {
			t.mu.RLock()
			s = t.codes[c]
			t.mu.RUnlock()
		}
		if s != nil && safeIs(s, target) {
			return true
		}
	}
	return false
}

// isSavedPermanent reports whether the codes hold the mark of Permanent. It alone
// says that a saved error is permanent, whatever a sentinel or a type of the table
// says of itself.
func isSavedPermanent(code string) bool {
	return slices.Contains(strings.Split(code, "+"), codePermanent)
}

// safeIs asks a registered sentinel, which may have an Is of its own: one
// that panics is no match.
func safeIs(s, target error) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	return sameError(s, target) || errors.Is(s, target)
}

func sameError(a, b error) bool {
	return reflect.TypeOf(a).Comparable() && reflect.TypeOf(b).Comparable() && a == b
}

// savedAs decodes a saved error of a registered type into target, as
// errors.As asks.
func (t *ErrorCodes) savedAs(code string, typed []byte, target any) bool {
	if t == nil || typed == nil {
		return false
	}
	if _, asked := target.(*interface{ Permanent() bool }); asked && !isSavedPermanent(code) {
		return false
	}
	want := reflect.TypeOf(target)
	if want == nil || want.Kind() != reflect.Pointer {
		return false
	}
	var saved typedError
	if unmarshal(typed, &saved) != nil || !slices.Contains(strings.Split(code, "+"), saved.Code) {
		return false
	}
	t.mu.RLock()
	typ := t.types[saved.Code]
	t.mu.RUnlock()
	if typ == nil || !typ.AssignableTo(want.Elem()) {
		return false
	}
	v := reflect.New(typ)
	if unmarshal(saved.Value, v.Interface()) != nil {
		return false
	}
	reflect.ValueOf(target).Elem().Set(v.Elem())
	return true
}

// save is err as the journal keeps it.
func (t *ErrorCodes) save(err error) *journal.SavedError {
	if err == nil {
		return nil
	}
	s := &journal.SavedError{Msg: err.Error(), Call: callKey(err)}
	s.Code, s.Type = t.encode(err)
	return s
}

// CallError is what a failed call returns, the same on the pass that ran it
// and on every later one. errors.Is works for every error this package exports
// and for the ones the host registered with [ErrorCodes]; errors.As for the types
// registered with [RegisterErrorType]. Any other error of the action is its text
// here: its value is seen only inside the action.
//
// [CallError.Code] has three codes that no exported error stands for. "abandoned":
// the worker died during the call as often as the engine allows (its MaxReclaims),
// or one try was cut off, by a crash or a stop, and could not start again before
// its policy's Until. Nobody knows whether it was done: look at the provider before
// you repeat it. "permanent": the error was marked with [Permanent], as [IsPermanent]
// reports. "partial": the last answer was such an error, and it does not speak for all
// that was done. Of a Call: other work of the child stands, or may, and was not given
// back. The text names it, unless the child's last error was "partial" already: then
// look at the child's run. Of another call: an earlier try, or an attempt before a
// reset, did the work, or may have.
type CallError struct {
	Message  string // the text of the last try's error, as it was saved
	Attempts int    // the tries the call made

	// call and code are set only where the library builds the error, so an
	// app can neither build nor edit a trusted one.
	call, code string
	table      *ErrorCodes
	typed      []byte
	child      *RunError // a Call: how the child ended
	probe      *seal.Probe
}

// Call is the failed call's key, "build#0".
func (e *CallError) Call() string { return e.call }

// Code is the error's codes, joined with "+".
func (e *CallError) Code() string { return e.code }

// Error names the call and says what went wrong.
func (e *CallError) Error() string { return e.call + ": " + e.Message }

// SavedCode is the code the call's error was saved under.
func (e *CallError) SavedCode() string { return e.code }

// Is reports whether the saved codes stand for target.
func (e *CallError) Is(target error) bool {
	if e.table.savedIs(e.code, target) {
		return true
	}
	if e.probe != nil && target != errAbandoned && !e.table.has(target) {
		e.probe.Unregistered(e.call, fmt.Sprintf("%q", target))
	}
	return false
}

// As finds an error of a registered type.
func (e *CallError) As(target any) bool {
	if e.table.savedAs(e.code, e.typed, target) {
		return true
	}
	if t := reflect.TypeOf(target); e.probe != nil && t != nil && t.Kind() == reflect.Pointer && !e.table.hasType(t.Elem()) && !isOwnType(t.Elem()) {
		e.probe.Unregistered(e.call, t.Elem().String())
	}
	return false
}

// has reports whether some code stands for a sentinel.
func (t *ErrorCodes) has(target error) bool {
	codes := []string{}
	for c := range builtin {
		codes = append(codes, c)
	}
	if t != nil {
		t.mu.RLock()
		codes = slices.AppendSeq(codes, maps.Keys(t.codes))
		t.mu.RUnlock()
	}
	return t.savedIs(strings.Join(codes, "+"), target)
}

func (t *ErrorCodes) hasType(typ reflect.Type) bool {
	if t == nil {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return slices.ContainsFunc(slices.Collect(maps.Values(t.types)), func(r reflect.Type) bool { return r.AssignableTo(typ) })
}

// isOwnType reports whether an error type is this package's own.
func isOwnType(t reflect.Type) bool {
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t.PkgPath() == reflect.TypeFor[CallError]().PkgPath()
}

// Unwrap returns the child's *RunError when a Call failed because its child
// did.
func (e *CallError) Unwrap() error {
	if e.child == nil {
		return nil
	}
	return e.child
}

// callError is a failed call's error in this pass, watched by a test's probe.
func (p *pass) callError(r journal.Record) *CallError {
	e := callError(p.codes, r)
	e.probe = seal.ProbeOf(p.base)
	return e
}

// callError rebuilds a failed call's error from its record.
func callError(t *ErrorCodes, r journal.Record) *CallError {
	e := &CallError{Attempts: r.Tries, table: t, call: r.Key}
	if r.Err == nil {
		return e
	}
	e.Message, e.code, e.typed = r.Err.Msg, r.Err.Code, r.Err.Type
	c := r.Err.End
	// The error of another run that the action returned as it was may be a no, and the
	// action never said that it did nothing itself.
	passedOn := c == nil && !r.Definite && !r.ReadOnly && !r.NoEffect
	partial := passedOn && r.Unknown() ||
		r.Definite && r.Unknown() || // the no speaks for its own try alone, and an earlier one may have acted
		c != nil && !c.Definite && !c.NoEffect && !c.NothingLeft // nobody said what the child left: an end from before that was saved
	if partial {
		e.code = journal.AsPartial(e.code)
	}
	if c != nil {
		code := c.Code
		if partial {
			code = journal.AsPartial(code)
		}
		e.child = runError(t, RunRef(c.Ref), c.Status, c.Err, code, c.Type, c.Call)
	}
	return e
}

// savedError is a flow's error rebuilt from saved bytes.
type savedError struct {
	msg, code, call string
	typed           []byte
	table           *ErrorCodes
}

func (e *savedError) Error() string { return e.msg }

// SavedCode is the code the error was saved under.
func (e *savedError) SavedCode() string { return e.code }

// CallKey is the key of the failed call the error came from, "" for none.
func (e *savedError) CallKey() string { return e.call }

func (e *savedError) Is(target error) bool { return e.table.savedIs(e.code, target) }
func (e *savedError) As(target any) bool   { return e.table.savedAs(e.code, e.typed, target) }

// errorFromSaved is the only form of an error a host hands to an Observer or a hook:
// the error rebuilt from what was saved (codes kept, so errors.Is and
// ErrorCodes.Code work), never the live error, whose text or fields may quote
// a payload that the save leaves out. nil when nothing was saved. The engine
// reaches it through hostkit.Shown.
func errorFromSaved(t *ErrorCodes, status RunStatus, s *journal.SavedError) error {
	if s == nil {
		return nil
	}
	return endError(t, status, s.Msg, s.Code, s.Type, s.Call)
}

// endError is the error of a run that ended in this status.
func endError(t *ErrorCodes, status RunStatus, msg, code string, typed []byte, call string) error {
	if status == StatusCancelled {
		if msg == "" {
			return ErrCancelled
		}
		code = joinCode(code, "cancelled")
	}
	if status == StatusChanged {
		code = joinCode(code, "changed")
	}
	if msg == "" {
		msg = "workflow: run " + string(status)
	}
	return &savedError{msg: msg, code: code, call: call, typed: typed, table: t}
}

func joinCode(code, more string) string {
	if code == "" {
		return more
	}
	if slices.Contains(strings.Split(code, "+"), more) {
		return code
	}
	return code + "+" + more
}
