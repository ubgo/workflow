package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"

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
	// ErrNoDryRun: a rehearsal reached work that cannot be rehearsed.
	ErrNoDryRun = errors.New("workflow: call cannot be dry-run")
	// ErrNotFound: there is no such run or record.
	ErrNotFound = journal.ErrNotFound
	// ErrRunEnded: the run was found and has ended; it does not match
	// ErrNotFound.
	ErrRunEnded = journal.ErrRunEnded
	// ErrExists: a run with this key exists. Start returns it with that run's
	// handle.
	ErrExists = journal.ErrExists
	// ErrKeyConflict: the same key, or run id, with another input. It matches
	// ErrExists too.
	ErrKeyConflict = journal.ErrKeyConflict
	// ErrSkipped: the limit is full, and it says SkipWhenFull.
	ErrSkipped = errors.New("workflow: not started, the limit is full")
	// ErrSecret: a value whose type has a WorkflowSecret method would be saved.
	ErrSecret = errors.New("workflow: a secret value would be saved")
	// ErrDecode: saved bytes do not decode into the type that reads them.
	ErrDecode = errors.New("workflow: saved bytes do not decode into this type")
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
	codeAbandoned = "abandoned" // the call was running at every one of MaxReclaims crashes
)

// builtin are the bare codes every table has.
var builtin = map[string]error{
	codePermanent: errPermanent, "timeout": ErrTimeout, "exists": ErrExists, "keyconflict": ErrKeyConflict, "nodryrun": ErrNoDryRun,
	"changed": ErrChanged, "misuse": ErrMisuse, "decode": ErrDecode, "secret": ErrSecret, "notfound": ErrNotFound, "cancelled": ErrCancelled,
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
	if err := t.free(code); err != nil {
		return err
	}
	if t.codes == nil {
		t.codes = map[string]error{}
	}
	t.codes[code] = sentinel
	return nil
}

// free checks a new code (t.mu held).
func (t *ErrorCodes) free(code string) error {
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
// finds them on every pass. What E does not encode is lost.
func RegisterErrorType[E error](t *ErrorCodes, code string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := t.free(code); err != nil {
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

// encode returns err's codes, and its JSON when its type is registered.
func (t *ErrorCodes) encode(err error) (string, []byte) {
	var out []string
	var typed []byte
	match := func(m map[string]error) {
		for code, s := range m {
			if errors.Is(err, s) {
				out = append(out, code)
			}
		}
	}
	match(builtin)
	if IsPermanent(err) && !slices.Contains(out, codePermanent) {
		out = append(out, codePermanent)
	}
	if errors.Is(err, errAbandoned) {
		out = append(out, codeAbandoned)
	}
	if t != nil {
		t.mu.RLock()
		defer t.mu.RUnlock()
		match(t.codes)
		for code, typ := range t.types {
			v := reflect.New(typ)
			if errors.As(err, v.Interface()) {
				if b, jerr := json.Marshal(v.Interface()); jerr == nil && typed == nil {
					out, typed = append(out, code), b
				}
			}
		}
	}
	slices.Sort(out)
	return strings.Join(out, "+"), typed
}

var errAbandoned = errors.New("workflow: abandoned")

// savedIs reports whether a saved code stands for target in this table.
func (t *ErrorCodes) savedIs(code string, target error) bool {
	if code == "" || target == nil {
		return false
	}
	var own map[string]error
	if t != nil {
		t.mu.RLock()
		defer t.mu.RUnlock()
		own = t.codes
	}
	for _, c := range strings.Split(code, "+") {
		s := builtin[c]
		if s == nil {
			s = own[c]
		}
		if s != nil && (sameError(s, target) || errors.Is(s, target)) {
			return true
		}
	}
	return false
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
	want := reflect.TypeOf(target)
	if want == nil || want.Kind() != reflect.Pointer {
		return false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, c := range strings.Split(code, "+") {
		typ := t.types[c]
		if typ == nil || !typ.AssignableTo(want.Elem()) {
			continue
		}
		v := reflect.New(typ)
		if json.Unmarshal(typed, v.Interface()) != nil {
			return false
		}
		reflect.ValueOf(target).Elem().Set(v.Elem())
		return true
	}
	return false
}

// save is err as the journal keeps it.
func (t *ErrorCodes) save(err error) *journal.SavedError {
	if err == nil {
		return nil
	}
	s := &journal.SavedError{Msg: err.Error()}
	s.Code, s.Type = t.encode(err)
	return s
}

// CallError is what a failed call returns, the same on the pass that ran it
// and on every later one. errors.Is works for the built-in codes and the ones
// the host registered; the live error's type is seen only inside the action.
type CallError struct {
	Call     string // "build#0"
	Message  string
	Code     string // the error's codes, joined with "+"
	Attempts int    // the tries the call made

	table *ErrorCodes
	typed []byte
	child *RunError // a Call: how the child ended
}

// Error names the call and says what went wrong.
func (e *CallError) Error() string { return e.Call + ": " + e.Message }

// Is reports whether the saved codes stand for target.
func (e *CallError) Is(target error) bool { return e.table.savedIs(e.Code, target) }

// As finds an error of a registered type.
func (e *CallError) As(target any) bool { return e.table.savedAs(e.Code, e.typed, target) }

// Unwrap returns the child's *RunError when a Call failed because its child
// did.
func (e *CallError) Unwrap() error {
	if e.child == nil {
		return nil
	}
	return e.child
}

// callError rebuilds a failed call's error from its record.
func callError(t *ErrorCodes, r journal.Record) *CallError {
	e := &CallError{Call: r.Key, Attempts: r.Tries, table: t}
	if r.Err == nil {
		return e
	}
	e.Message, e.Code, e.typed = r.Err.Msg, r.Err.Code, r.Err.Type
	if c := r.Err.End; c != nil {
		e.child = &RunError{Ref: RunRef(c.Ref), Status: c.Status, Resumable: !c.Status.Ended(), Err: endError(t, c.Status, c.Err, c.Code, nil)}
	}
	return e
}

// savedError is a flow's error rebuilt from saved bytes.
type savedError struct {
	msg, code string
	typed     []byte
	table     *ErrorCodes
}

func (e *savedError) Error() string        { return e.msg }
func (e *savedError) Is(target error) bool { return e.table.savedIs(e.code, target) }
func (e *savedError) As(target any) bool   { return e.table.savedAs(e.code, e.typed, target) }

// endError is the error of a run that ended in this status.
func endError(t *ErrorCodes, status RunStatus, msg, code string, typed []byte) error {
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
	return &savedError{msg: msg, code: code, typed: typed, table: t}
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
