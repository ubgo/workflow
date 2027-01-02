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
// The policy that [Retry] gives to a call may be computed in the body, from the input and
// from what calls returned, such as an Until that is the rest of a customer's half hour.
// Then every pass computes the same one. Do not make it from the clock or from a variable
// of the process: each pass asks the policy that it has itself, and nobody is told that
// two of them differ.
//
// The zero policy is no retry: a try that failed is the last. One that a crash or a
// stop of the worker cut off did not fail, and is made again all the same, so an
// action may run twice with this policy too.
//
// With Attempts it ends after that many tries, with Until at that time, and with both at
// whichever comes first. One that has a delay and neither of the two never retries, and nobody
// means that: it is refused with ErrMisuse, by Define and by the call, and so is a field below
// 0 or a Jitter above 1, but for the Until of a call. The backoff doubles; a curve of its own
// is DelayFor.
type RetryPolicy struct {
	Attempts int           // tries in all, the first included, without those a crash cut off; 1: no retry
	Initial  time.Duration // the first delay, doubled up to Max; 0: the next try is due at once
	Max      time.Duration // the longest delay of the backoff; 0: no bound. It does not cut one from RetryAfter or DelayFor
	Jitter   float64       // from 0 to 1: 0.2 moves each delay by up to 20% either way, never past Max
	// No try starts this long after the first one, also when the run was stopped or was paused or
	// waited in a queue meanwhile. A reset that makes the call again gives it the whole time again.
	// When the next try would be due then or later, the call, or the job, fails at once with the
	// last error and does not wait for the time to pass. So a failure does not say that the time is
	// over. Set it well above the worker's poll; 0: no end. For a time you compute for one call, as
	// with time.Until, give -1 when it is exactly 0. Below 0 the time is over already: the first
	// try is made, as with any Until, and no second one. For no try at all give the call a Timeout
	// below 0. Define refuses an Until below 0. Alone, with Initial 0, the tries follow each other
	// with no pause until then: give it a delay.
	Until time.Duration
	// DelayFor chooses the delay for an error: true waits that long, false uses the
	// backoff. A time below 0 counts as 0. It never stops a retry; Permanent does.
	DelayFor func(err error) (time.Duration, bool)
}

// check refuses a policy that cannot mean what it says.
func (p RetryPolicy) check() error {
	switch {
	case p.Attempts < 0 || p.Until < 0 || p.Initial < 0 || p.Max < 0 || p.Jitter < 0:
		return fmt.Errorf("%w: a RetryPolicy with a field below 0: Attempts %d, Initial %v, Max %v, Jitter %v, Until %v", ErrMisuse, p.Attempts, p.Initial, p.Max, p.Jitter, p.Until)
	case p.Jitter > 1 || math.IsNaN(p.Jitter):
		return fmt.Errorf("%w: a RetryPolicy with a Jitter of %v: it is a share of the delay from 0 to 1, such as 0.2 for 20%%", ErrMisuse, p.Jitter)
	case p.Attempts == 0 && p.Until == 0 && (p.Initial > 0 || p.Max > 0 || p.Jitter > 0 || p.DelayFor != nil):
		return fmt.Errorf("%w: a RetryPolicy with a delay and neither Attempts nor Until never retries: Attempts is the number of tries, the first included", ErrMisuse)
	}
	return nil
}

// nextTry reports whether another try follows tries that ended, and when.
// first is when the first try started. The wake time is saved with the call,
// so a replay never draws the jitter again.
func (p RetryPolicy) nextTry(tries int, first, now time.Time, err error) (time.Time, bool) {
	if isMarkedPermanent(err) || neverSaved(err) || errors.Is(err, errPartial) || p.Attempts <= 0 && p.Until <= 0 || p.Attempts > 0 && tries >= p.Attempts {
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

// Permanent marks a definite answer: the provider refused, and no retry will change it.
// The call fails at once, and a reset that runs it again sends a new key, unless an
// attempt before did the work under the old one. Mark a declined card with it; leave a
// timeout unmarked.
//
// A check of your own, such as "the customer is closed", returns it before the action
// reads [CallKey]: then it counts for that try alone, the call may have happened, and it
// keeps its key. An action that read the key first asks the provider before it says no,
// since Permanent speaks for the earlier tries too, which used the same key, and a check
// of your own is no answer to a charge that an earlier try sent. An action that does not
// declare [Keyed] gets the same answer whenever an earlier try may have acted.
//
// Use it only when you know that nothing was done: it speaks for all that the action did,
// or the body of a plain job. When a charge went through and the parcel after it is
// refused, the no of the parcel is not the no of both, and a reset with a new key would
// charge again. Make each of them a Do. Only a plain job that read its key more than once,
// started a run or sent a signal is taken for one that may have done something, whatever
// it returns, and that is known of its last try alone: when an earlier one started a run,
// look for that run before you say no.
//
// The error of another run, returned as it is, is no such answer: it says nothing of what
// the action did itself. An action that only runs another flow, and did nothing else,
// passes on its no, and no other error, like this:
//
//	if workflow.IsPermanent(err) {
//		return out, workflow.Permanent(err)
//	}
//	return out, err
//
// Where a flow can go another way after the no, as to a second card, let the action ask
// the provider first whether the bill is paid by any card. After a reset the call that got
// a no is sent again under a new key, and may be done this time: then that charge stands
// beside the one of the second card.
//
// The mark counts for nothing around [ErrUnsaved], and around the error of a run that was
// refused and left work which was not given back. Around the error of a run that failed in
// another way, such as a timeout, it counts: with it you say that nothing which that run
// did stands, so look first. An action that gave the work back itself returns an error of
// its own.
//
// An action that asked two providers and joins their errors marks the no alone:
//
//	errors.Join(noReply, workflow.Permanent(declined))
//
// Where noReply is an error of your own with a method Permanent() bool that returns false,
// the whole is not permanent: the next try, and a reset, send the same key again. Without that
// method noReply says nothing, and the whole is a no, so give such an error the method.
//
// Permanent(nil) is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether an error is permanent, on every pass. An error type with
// its own Permanent() bool method counts too. So does the error of a Call whose child
// failed with a permanent one, and that of a whole run (Result, RunInline), but only when
// nothing the run did stands, or all of it was given back. A child that charged and was
// then refused a parcel gives false, and its text says "may still stand: charge#0". Ask
// undo.Plan before you pay or give back by that text, as the doc of package undo says. A
// call counts as work unless its action is ReadOnly or NoEffect. Of Result, Final and
// RunInline an error that is no *RunError is never permanent, nor is that of a run that
// stopped as changed.
//
// It is false too for a call whose last try was refused while an attempt before a reset
// did the work, or while an earlier try or attempt may have: only a refusal under the
// same key settles what nobody knew. So it is when that attempt made the call with
// another input, such as another amount: the refusal says nothing of the first, which
// stands beside it. NextKey is the exception: the no to the new request says nothing of
// what a [Keyed] action did under the replaced key, and is permanent all the same. The
// run's own error still names that work when the run ends on a permanent error. The same
// holds for what an older attempt did after it had gone on as new ([Flow.ContinueAsNew]) with
// another input than this one: a no is permanent, and only the run's own error names that work. And it
// is false for work that was done and whose result could not be saved ([ErrUnsaved]).
//
// An error that wraps another speaks for it: [Permanent], or a Permanent() that is true,
// covers an error inside that says it is not permanent, and a Permanent() that is false
// hides a mark inside. Of several errors joined into one, each has a say. A no does not
// speak for a failed call or run beside it of which nobody knows that nothing was done, nor
// for an error beside it whose Permanent() is false, such as a charge with no reply beside
// a card that was declined: the whole is not permanent then, in whatever order they stand.
// An error that says neither, as one of errors.New, changes nothing beside a no.
func IsPermanent(err error) bool { return isMarkedPermanent(err) && !isInDoubt(err, false) }

// isMarkedPermanent reports whether err says that it is permanent (readNo).
func isMarkedPermanent(err error) bool { return readNo(err, false) == saysNo }

// noAnswer is what an error says to the question whether it is a no.
type noAnswer int

const (
	saysNothing noAnswer = iota
	saysNo               // it is permanent
	saysDoubt            // it is not: an error of the app whose Permanent() is false
)

// readNo is the one reading of whether an error is a no: the retry, IsPermanent, the saved
// code and Definite all ask it, and isInDoubt beside it. An error with an answer speaks for
// all that it wraps. Of several joined ones a doubt wins over a no, in any order, and one
// with no answer says nothing. With own only a no of the action itself counts, and not that
// of another run, nor one that a type hides behind its Is or As.
func readNo(err error, own bool) noAnswer {
	saved := func(code string) noAnswer {
		if !own && isSavedPermanent(code) {
			return saysNo
		}
		return saysNothing
	}
	switch e := err.(type) {
	case nil, unsavedError:
		return saysNothing
	case permanentError:
		return saysNo
	case unsentError:
		if own {
			return saysNo
		}
	case *savedError:
		return saved(e.code)
	case *CallError:
		if own || isSavedPermanent(e.code) {
			return saved(e.code)
		}
	case *RunError:
		switch {
		case own:
			return saysNothing
		case e.Status == StatusChanged: // it stopped for its code or its input, and may have done work
			return saysDoubt
		}
	case interface{ Permanent() bool }:
		return answerOf(e.Permanent())
	default:
		if a := readHidden(err); a == saysDoubt || a == saysNo && !own {
			return a
		}
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		return readNo(e.Unwrap(), own)
	case interface{ Unwrap() []error }:
		all := saysNothing
		for _, x := range e.Unwrap() {
			all = max(all, readNo(x, own))
		}
		return all
	}
	return saysNothing
}

func answerOf(isNo bool) noAnswer {
	if isNo {
		return saysNo
	}
	return saysDoubt
}

// readHidden is the answer of an error that shows what it holds by methods Is and As.
func readHidden(err error) noAnswer {
	if e, ok := err.(interface{ Is(target error) bool }); ok && e.Is(errPermanent) {
		return saysNo
	}
	var p interface{ Permanent() bool }
	if e, ok := err.(interface{ As(target any) bool }); ok && e.As(&p) {
		return answerOf(p.Permanent())
	}
	return saysNothing
}

// isInDoubt reports whether err holds an error that says that work stands, or may.
// One with the code partial or unsaved says so whatever is around it. Any other
// failure of a call or a run says it too, unless it is permanent itself or marked:
// its author put Permanent around it, and knows what was done.
func isInDoubt(err error, marked bool) bool {
	if errors.Is(err, errPartial) || errors.Is(err, ErrUnsaved) {
		return true
	}
	switch e := err.(type) {
	case nil:
		return false
	case *CallError:
		return !marked && !isSavedPermanent(e.code)
	case *savedError:
		return !marked && !isSavedPermanent(e.code)
	case *RunError:
		return !marked && (e.Status == StatusChanged || !IsPermanent(e.Err))
	case permanentError:
		return isInDoubt(e.err, true)
	case interface{ Permanent() bool }:
		marked = marked || e.Permanent()
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		return isInDoubt(e.Unwrap(), marked)
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(e.Unwrap(), func(err error) bool { return isInDoubt(err, marked) })
	}
	return false
}

// tooLateError is the failure of a call or job whose next try would start past its
// policy's Until: its last error, or for a snooze that it ended too late. A try
// that was cut off is an unknown outcome, whatever failed before it: that error
// is quoted, and not matched.
func (t *ErrorCodes) tooLateError(what string, cut bool, last *journal.SavedError) *journal.SavedError {
	switch {
	case cut:
		err := fmt.Errorf("%w: a try of the %s was cut off, and no other may start past its policy's Until: nobody knows whether it acted", errAbandoned, what)
		if last != nil {
			err = fmt.Errorf("%w (the last error: %s)", err, last.Msg)
		}
		return saveError(t, err)
	case snoozeCode(last):
		return saveError(t, snoozeLimit(fmt.Sprintf("the %s's snooze ended past its policy's Until", what)))
	}
	if last == nil || last.Msg == "" && last.Code == "" && last.Type == nil && last.End == nil { // it says nothing
		return saveError(t, fmt.Errorf("workflow: no other try of the %s may start past its policy's Until, and nobody saved why the last one failed", what))
	}
	return last
}

// snoozeCode reports whether a saved error is a Snooze's.
func snoozeCode(s *journal.SavedError) bool {
	return s != nil && slices.Contains(strings.Split(s.Code, "+"), codeSnooze)
}

// Snooze, returned from an action, a Run function or a job's body, tries
// again after d without counting a try. A call snoozes at most 100 times and
// never past its policy's Until. A d below 0 counts as 0.
//
// Snooze, [RetryAfter] and [Permanent] may stand in one error. An error that wraps one of
// them, such as one of fmt.Errorf with %w, counts as it does. Together they mean:
//
//	Permanent(Snooze(d))                                 fails at once: Permanent speaks for what it wraps
//	Permanent(RetryAfter(d, err))                        fails at once
//	RetryAfter(d, Permanent(err))                        fails at once
//	errors.Join(Permanent(no), RetryAfter(d, err))       fails at once: a no counts beside an error that has no say
//	errors.Join(Permanent(no), Snooze(d))                snoozes for d, in any order: the next try sends the same key
//	RetryAfter(d, Snooze(e))                             snoozes for e
//	errors.Join(Snooze(d), Snooze(e))                    snoozes for d, the first
//	errors.Join(RetryAfter(d, err), RetryAfter(e, err))  waits d, the first
func Snooze(d time.Duration) error { return snoozeError{max(d, 0)} }

const maxSnoozes = 100

// RetryAfter is a failed try whose next one waits d instead of the backoff:
// a provider's Retry-After header. The policy's Max does not cut it. A d
// below 0 counts as 0. It counts as a try, so without a policy that allows another it
// fails like any error. So it is with a nil err: RetryAfter(d, nil) is an error too.
func RetryAfter(d time.Duration, err error) error {
	if err == nil {
		err = errors.New("workflow: retry later")
	}
	return retryAfterError{d: max(d, 0), err: err}
}
