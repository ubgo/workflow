package workflow

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/journal"
)

// RetryPolicy says how a call, or a job's whole body, tries again. It is
// code, never data: it is not saved with a run.
//
// Attempts 0 with Until 0 is no retry; Attempts 0 with Until set is as many
// tries as start before the deadline; with both set, whichever ends first. The
// backoff doubles; a curve of its own is DelayFor.
type RetryPolicy struct {
	Attempts int           // tries in all, the first included; 1: no retry
	Initial  time.Duration // the first delay, doubled up to Max; 0: the next try is due at once
	Max      time.Duration // the longest delay; 0: no bound
	Jitter   float64       // 0.2 moves each delay by up to 20% either way
	// No try starts this long after the first one, also when the run was stopped or
	// waited in a queue meanwhile. Set it well above the worker's poll; 0: no end.
	Until time.Duration
	// DelayFor chooses the delay for an error: true waits that long, false
	// uses the backoff. It never stops a retry; Permanent does.
	DelayFor func(err error) (time.Duration, bool)
}

// nextTry reports whether another try follows tries that ended, and when.
// first is when the first try started. The wake time is saved with the call,
// so a replay never draws the jitter again.
func (p RetryPolicy) nextTry(tries int, first, now time.Time, err error) (time.Time, bool) {
	if IsPermanent(err) || p.Attempts <= 0 && p.Until <= 0 || p.Attempts > 0 && tries >= p.Attempts {
		return time.Time{}, false
	}
	at := now.Add(p.delay(tries, err))
	if p.Until > 0 && !at.Before(first.Add(p.Until)) {
		return time.Time{}, false
	}
	return at, true
}

// untilPassed reports whether a try that starts now would start past Until. first is
// zero before the first try.
func (p RetryPolicy) untilPassed(first, now time.Time) bool {
	return p.Until > 0 && !first.IsZero() && !now.Before(first.Add(p.Until))
}

// delay is the wait after the tries-th failed try.
func (p RetryPolicy) delay(tries int, err error) time.Duration {
	var after retryAfterError
	if errors.As(err, &after) {
		return after.d
	}
	if p.DelayFor != nil {
		if d, ok := p.DelayFor(err); ok {
			return max(d, 0)
		}
	}
	d := p.Initial
	for i := 1; i < tries && d > 0; i++ {
		if d > math.MaxInt64/2 {
			d = math.MaxInt64
			break
		}
		d *= 2
		if p.Max > 0 && d >= p.Max {
			break
		}
	}
	if p.Max > 0 && d > p.Max {
		d = p.Max
	}
	if p.Jitter > 0 {
		if f := float64(d) * (1 + p.Jitter*(2*rand.Float64()-1)); f < math.MaxInt64 {
			d = time.Duration(f)
		}
		if p.Max > 0 {
			d = min(d, p.Max)
		}
	}
	return max(d, 0)
}

type permanentError struct{ err error }

func (e permanentError) Error() string        { return e.err.Error() }
func (e permanentError) Unwrap() error        { return e.err }
func (e permanentError) Is(target error) bool { return target == errPermanent }

var errPermanent = errors.New("workflow: permanent")

// Permanent marks a definite answer: the provider refused, and no retry will
// change it. The call fails at once, and a reset that runs it again sends a
// new key. Mark a declined card with it; leave a timeout unmarked.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether an error is permanent, on every pass. An error
// type with its own Permanent() bool method counts too.
func IsPermanent(err error) bool {
	if errors.Is(err, errPermanent) {
		return true
	}
	var p interface{ Permanent() bool }
	return errors.As(err, &p) && p.Permanent()
}

// isDefinite reports whether a failure is the provider's own no, after which a
// request made again needs a new key. The failure of another run, which an
// action started and returns, is permanent when that run's was, and it says
// nothing about what the action itself did: only a mark around it does.
func isDefinite(err error) bool {
	switch e := err.(type) {
	case nil, *CallError, *RunError, unsavedError:
		return false
	case unsentError, permanentError:
		var u unsavedError
		return !errors.As(err, &u)
	case interface{ Permanent() bool }:
		return e.Permanent()
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		return isDefinite(e.Unwrap())
	case interface{ Unwrap() []error }:
		var u unsavedError
		return slices.ContainsFunc(e.Unwrap(), isDefinite) && !errors.As(err, &u)
	}
	return false
}

// unsentError is a call that failed before anything was sent: its input could
// not be encoded or hashed. A definite no, which its policy may still retry.
type unsentError struct{ err error }

func (e unsentError) Error() string { return "nothing was sent: " + e.err.Error() }
func (e unsentError) Unwrap() error { return e.err }

func isUnsent(err error) bool {
	var u unsentError
	return errors.As(err, &u)
}

// unsavedError is a result that cannot be saved: the work ran, so no retry
// follows, and its effect may stand, so it is not a definite no either.
type unsavedError struct{ err error }

func (e unsavedError) Error() string   { return e.err.Error() }
func (e unsavedError) Unwrap() error   { return e.err }
func (e unsavedError) Permanent() bool { return true }

// tooLateError is the failure of a call or job whose next try would start past its
// policy's Until (design 4.6): its last error, or for a snooze that it ended
// too late. A try that was cut off is an unknown outcome, whatever failed
// before it: that error is quoted, and not matched.
func (t *ErrorCodes) tooLateError(what string, cut bool, last *journal.SavedError) *journal.SavedError {
	switch {
	case cut:
		err := fmt.Errorf("%w: a try of the %s was cut off, and no other may start past its policy's Until: nobody knows whether it acted", errAbandoned, what)
		if last != nil {
			err = fmt.Errorf("%w (the last error: %s)", err, last.Msg)
		}
		return t.save(err)
	case snoozeCode(last):
		return t.save(snoozeLimit(fmt.Sprintf("the %s's snooze ended past its policy's Until", what)))
	}
	if last == nil || last.Msg == "" && last.Code == "" && last.Type == nil && last.End == nil { // it says nothing
		return t.save(fmt.Errorf("workflow: no other try of the %s may start past its policy's Until, and nobody saved why the last one failed", what))
	}
	return last
}

// snoozeCode reports whether a saved error is a Snooze's.
func snoozeCode(s *journal.SavedError) bool {
	return s != nil && slices.Contains(strings.Split(s.Code, "+"), codeSnooze)
}

type snoozeError struct{ d time.Duration }

func (e snoozeError) Error() string { return "workflow: snooze for " + e.d.String() }

// Is gives a Snooze the built-in code snooze.
func (e snoozeError) Is(target error) bool { return target == errSnooze }

// Snooze, returned from an action, a Run function or a job's body, tries
// again after d without counting a try. A call snoozes at most 100 times and
// never past its policy's Until.
func Snooze(d time.Duration) error { return snoozeError{max(d, 0)} }

const maxSnoozes = 100

// snoozeDelay returns the delay err asks for when it is a Snooze.
func snoozeDelay(err error) (time.Duration, bool) {
	var s snoozeError
	if errors.As(err, &s) {
		return s.d, true
	}
	return 0, false
}

type retryAfterError struct {
	d   time.Duration
	err error
}

func (e retryAfterError) Error() string { return e.err.Error() }
func (e retryAfterError) Unwrap() error { return e.err }

// RetryAfter is a failed try whose next one waits d instead of the backoff:
// a provider's Retry-After header. It counts as a try, so without a policy
// that allows another it fails like any error.
func RetryAfter(d time.Duration, err error) error {
	if err == nil {
		err = errors.New("workflow: retry later")
	}
	return retryAfterError{d: max(d, 0), err: err}
}
