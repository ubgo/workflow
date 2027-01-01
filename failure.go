package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ubgo/workflow/journal"
)

// This file holds the errors the core marks a failure with, and what it asks an
// error: whose failure it is, what it means for the call or the run, and how it
// is read when app code made it. A panic of host code has its mark in hook.go,
// and an error rebuilt from what was saved is in errors.go.

// interruption is a pass its host cancelled: the run was cancelled, its lease
// was lost, or the host is stopping. A call that fails meanwhile failed
// because of it, so its error is not saved.
type interruption struct{ cause error }

func (e interruption) Error() string { return "workflow: the pass was stopped: " + e.cause.Error() }
func (e interruption) Unwrap() error { return e.cause }

// storeError is the store's or the host's failure during a pass
// (a dropped connection, a full disk). It is never the flow's: the pass ends
// with nothing settled and no try counted, and the run comes back.
type storeError struct{ err error }

func (e storeError) Error() string {
	return "workflow: the store failed during the pass: " + e.err.Error()
}
func (e storeError) Unwrap() error { return e.err }

// asStoreError keeps the contract's own errors and the lost lease, and marks
// anything else as the store's.
func asStoreError(err error) error {
	if isGiveBack(err) || errors.Is(err, journal.ErrLeaseLost) || errors.Is(err, ErrKeyConflict) || errors.Is(err, ErrMisuse) || errors.Is(err, ErrNotFound) {
		return err
	}
	return storeError{err}
}

// giveBack is a codec that cannot work now, or not on this host: the run is
// given back, for later or for another host, and nothing about it is saved.
type giveBack struct {
	err     error
	sealing bool // the codec was asked to write
}

func (e giveBack) Error() string { return "workflow: the codec cannot work now: " + e.err.Error() }
func (e giveBack) Unwrap() error { return e.err }

// codecFailure sorts a codec's error: a giveBack, or the error as it is, which
// no wait and no other host mends.
func codecFailure(err error) error {
	var missing *journal.MissingKeyError
	if journal.Temporary(err) || errors.As(err, &missing) {
		return giveBack{err: err}
	}
	return err
}

// isGiveBack reports whether a codec could not work now, so nothing is said of
// the call or the run.
func isGiveBack(err error) bool {
	var g giveBack
	return errors.As(err, &g)
}

// missingKeys is what this host lacked to read or match the run, so it waits for a
// host that has it. A key for sealing is none of that: each host seals under its
// own, so one without this key can go on with the run.
func missingKeys(err error) []string {
	var back giveBack
	var missing *journal.MissingKeyError
	if errors.As(err, &back) && back.sealing || !errors.As(err, &missing) {
		return nil
	}
	return []string{missing.Need}
}

// unopened is a payload its codec refuses: bytes of another run, changed bytes,
// or a key that is not the one it was sealed with. No change of the code is
// behind it.
type unopened struct{ err error }

func (e unopened) Error() string { return "the payload does not open: " + e.err.Error() }
func (e unopened) Unwrap() error { return e.err }

// requiredError is a field marked as required that the saved JSON lacks; path is
// where, and may hold a map's key.
type requiredError struct{ path string }

func (e requiredError) Error() string { return "required field " + e.path + " is missing" }

// undecoded is a decoder's failure inside an error that will be saved. Its text
// may quote the value, and its cause says nothing about the call, so it is not
// unwrapped.
type undecoded struct{ err error }

func (e undecoded) Error() string { return e.err.Error() }

// withoutValue is what a saved error says of the failure: the types, never the
// value.
func (e undecoded) withoutValue() string {
	var mismatch *json.UnmarshalTypeError
	var syntax *json.SyntaxError
	var missing requiredError
	switch {
	case errors.As(e.err, &unopened{}):
		return "the payload does not open: it is another run's, or it was changed"
	case errors.As(e.err, &mismatch):
		kind, _, _ := strings.Cut(mismatch.Value, " ") // "number 300": the rest is the value
		in := ""
		if mismatch.Struct != "" { // the type's name; the path to the field may hold a map's key
			in = " in " + mismatch.Struct
		}
		return fmt.Sprintf("a JSON %s does not fit %s%s", kind, mismatch.Type, in)
	case errors.As(e.err, &syntax):
		return "it is not JSON"
	case errors.As(e.err, &missing):
		path, _, _ := strings.Cut(missing.path, "[") // what follows may be a map's key
		return "a required field is missing at " + strconv.Quote(path)
	}
	return "it does not fit the type"
}

// undecodedIn adds every decoder's failure inside err to us: a flow may join the
// errors of two calls.
func undecodedIn(err error, us []undecoded) []undecoded {
	switch e := err.(type) {
	case undecoded:
		return append(us, e)
	case interface{ Unwrap() error }:
		return undecodedIn(e.Unwrap(), us)
	case interface{ Unwrap() []error }:
		for _, x := range e.Unwrap() {
			us = undecodedIn(x, us)
		}
	}
	return us
}

// changed is ErrChanged and why, with a text of its own (changedBy).
type changed struct {
	text string
	why  error
}

func (e changed) Error() string   { return e.text }
func (e changed) Unwrap() []error { return []error{ErrChanged, e.why} }

// changedBy is ErrChanged with why, whose text says "workflow: " once: a
// decode error inside starts with the same prefix.
func changedBy(why error) error {
	text := strings.Replace(why.Error(), ErrDecode.Error(), strings.TrimPrefix(ErrDecode.Error(), "workflow: "), 1)
	return changed{text: ErrChanged.Error() + ": " + text, why: why}
}

// permanentError is what Permanent returns: the definite answer of whoever was
// asked.
type permanentError struct{ err error }

func (e permanentError) Error() string        { return e.err.Error() }
func (e permanentError) Unwrap() error        { return e.err }
func (e permanentError) Is(target error) bool { return target == errPermanent }

// errPermanent is what every permanentError matches, so its saved form keeps the code.
var errPermanent = errors.New("workflow: permanent")

// unsentError is a call that failed before anything was sent: its input could
// not be encoded or hashed. A definite no, which its policy may still retry.
type unsentError struct{ err error }

func (e unsentError) Error() string { return "nothing was sent: " + e.err.Error() }
func (e unsentError) Unwrap() error { return e.err }

// isUnsent reports whether the call failed before anything was sent.
func isUnsent(err error) bool {
	var u unsentError
	return errors.As(err, &u)
}

// unsavedError is a result that no try can save: JSON would lose it. The work
// ran, so no retry follows, and its effect may stand, so nobody said no, also when
// the error inside is marked permanent. It has no Unwrap, which would show that mark.
type unsavedError struct{ err error }

func (e unsavedError) Error() string { return e.err.Error() }

// Is matches ErrUnsaved and what the error inside matches, but for the mark.
func (e unsavedError) Is(target error) bool {
	return target == ErrUnsaved || target != errPermanent && errors.Is(e.err, target)
}

// As finds what the error inside holds, but for one that says it is permanent.
func (e unsavedError) As(target any) bool {
	if _, asked := target.(*interface{ Permanent() bool }); asked {
		return false
	}
	return errors.As(e.err, target)
}

// untoldError is an error that somebody marked permanent and that says nothing of what its run
// did: the store's, the codec's, or why a ctx ended. A charge may stand, so nobody said no.
// It has no Unwrap, which would show the mark.
type untoldError struct{ err error }

func (e untoldError) Error() string   { return e.err.Error() }
func (e untoldError) Permanent() bool { return false }

// Is matches what the error inside matches, but for the mark.
func (e untoldError) Is(target error) bool { return target != errPermanent && errors.Is(e.err, target) }

// As finds what the error inside holds. What asks for Permanent has found this error itself.
func (e untoldError) As(target any) bool { return errors.As(e.err, target) }

// untold is err as RunInline and Result return it. A *RunError says itself what the run did.
func untold(err error) error {
	if _, ok := err.(*RunError); ok || err == nil {
		return err
	}
	isMarked, err := readSafely(err, "in the error of a run", func(err error, _ bool) bool { return isMarkedPermanent(err) })
	if isMarked {
		return untoldError{err}
	}
	return err
}

// unsealedError is a result the codec did not take: the work ran, and nobody has its
// answer. Its policy may try again, since the codec may work later. Of the codec's
// error it keeps the text alone, so it is neither permanent nor a definite no.
type unsealedError string

func (e unsealedError) Error() string {
	return "the work ran and its result could not be sealed: " + string(e)
}
func (e unsealedError) Is(target error) bool { return target == ErrUnsaved }

// neverSaved reports whether the work was done and no other try would save its result.
func neverSaved(err error) bool {
	var u unsealedError
	return errors.Is(err, ErrUnsaved) && !errors.As(err, &u)
}

// isDefinite reports whether a failure is the provider's own no, after which a
// request made again needs a new key. The failure of another run, which an
// action started and returns, is permanent when that run's was, and it says
// nothing about what the action itself did: only a mark around it does. And no mark
// speaks for work beside it that stands, or may.
func isDefinite(err error) bool { return readNo(err, true) == saysNo && !isInDoubt(err, false) }

// snoozeError is what Snooze returns: no failure, the call or job runs again
// after d.
type snoozeError struct{ d time.Duration }

func (e snoozeError) Error() string { return "workflow: snooze for " + e.d.String() }

// Is gives a Snooze the built-in code snooze.
func (e snoozeError) Is(target error) bool { return target == errSnooze }

// snoozeDelay returns the delay err asks for when it is a Snooze, or holds one that no
// error around it covers with a no: Permanent speaks for what it wraps (readNo). Beside a
// joined no a Snooze counts, since the next try then sends the same key.
func snoozeDelay(err error) (time.Duration, bool) {
	switch e := err.(type) {
	case nil:
		return 0, false
	case snoozeError:
		return e.d, true
	case permanentError:
		return 0, false
	case interface{ Permanent() bool }:
		if e.Permanent() {
			return 0, false
		}
	}
	var s snoozeError
	if e, ok := err.(interface{ As(target any) bool }); ok && e.As(&s) {
		return s.d, true
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		return snoozeDelay(e.Unwrap())
	case interface{ Unwrap() []error }:
		for _, x := range e.Unwrap() {
			if d, ok := snoozeDelay(x); ok {
				return d, true
			}
		}
	}
	return 0, false
}

// snoozeLimit is a call's failure for a snooze that does not fit.
type snoozeLimit string

func (e snoozeLimit) Error() string { return "workflow: " + string(e) }

// retryAfterError is what RetryAfter returns: a failed try whose next one waits d.
type retryAfterError struct {
	d   time.Duration
	err error
}

func (e retryAfterError) Error() string { return e.err.Error() }
func (e retryAfterError) Unwrap() error { return e.err }

// failure is what an error that stopped a pass means for its run.
type failure struct {
	end   journal.PassEnd // how the pass ends
	waits bool            // the lease holds, so the calls in flight are waited for
}

// classify is the one place that decides what a fault means. The first that
// holds wins: the run's own cancel, whatever gives the run back with nothing
// settled, the end of a replay, code that changed; any other error fails the run.
// It runs the error's own methods, so an error app code may have made is
// classified under readSafely (classifyFault).
func classify(err error) failure {
	var ie interruption
	var se storeError
	var re *journal.ReplayEnd
	switch {
	case errors.As(err, &ie) && errors.Is(ie.cause, ErrCancelled):
		return failure{end: journal.PassCancelled}
	case errors.As(err, &ie), errors.As(err, &se), isGiveBack(err), errors.Is(err, journal.ErrLeaseLost), errors.As(err, new(hookPanic)):
		return failure{end: journal.PassLost, waits: !errors.Is(err, journal.ErrLeaseLost)}
	case errors.As(err, &re):
		return failure{end: journal.PassReplayed}
	case errors.Is(err, ErrChanged):
		return failure{end: journal.PassChanged, waits: true}
	}
	return failure{end: journal.PassFailed, waits: true}
}

// classifyFault classifies an error whose own methods may panic: the plain error
// that then stands in for it decides.
func classifyFault(err error) failure {
	f, _ := readSafely(err, "in the run's error", func(err error, _ bool) failure { return classify(err) })
	return f
}

// readSafely is the one place the core reads an error app code made, and
// runs app code on it: the error's own methods (Error, Unwrap, Is, As,
// Permanent), the codes table's matches and a policy's DelayFor run only
// inside read. When one panics, read runs again with plain set, on a plain
// error that carries the panic, and that error stands in for err: the try or
// the body fails once with it under its policy, the After runs once with it,
// and no record is left running. With plain set, read calls no
// app code: the error has no methods of the app's, and a policy's DelayFor is
// skipped.
func readSafely[T any](err error, where string, read func(err error, plain bool) T) (out T, used error) {
	defer func() {
		if v := recover(); v != nil {
			used = markLike(err, panicError(where, v))
			out = read(used, true)
		}
	}()
	return read(err, false), err
}

// markLike puts the core's own mark around err, if it has one, around the
// plain error that stands in for it: a call that was never sent is still a
// definite no, and a pass that was stopped is still stopped.
func markLike(err, plain error) error {
	switch err.(type) {
	case unsentError:
		return unsentError{plain}
	case unsavedError:
		return unsavedError{plain}
	case interruption:
		return interruption{plain}
	}
	return plain
}

// safeError is an error app code made (a marshaler's, a cancel's cause), safe to
// read from here on: read once in every way the core reads one, and replaced
// by a plain error when that panics.
func safeError(err error, where string) error {
	if err == nil {
		return nil
	}
	_, used := readSafely(err, where, func(err error, _ bool) struct{} { probeError(err); return struct{}{} })
	return used
}

// probeError asks an error everything the core ever asks one outside readSafely: a
// method of its own that panics does so here.
func probeError(err error) {
	_ = undecoded{err}.Error()
	_ = undecoded{err}.withoutValue()
	_ = codecFailure(err)
	_ = asStoreError(err)
	_ = classify(err)
	_, _ = snoozeDelay(err)
	_, _, _ = isUnsent(err), isDefinite(err), neverSaved(err)
	_ = wrapsCall(err, "")
	_, _ = callAndCode(nil, err)
}

// saveAny is p.save for an error app code may have made.
func (p *pass) saveAny(err error, where string) (*journal.SavedError, error) {
	return readSafely(err, where, func(err error, _ bool) *journal.SavedError { return p.save(err) })
}
