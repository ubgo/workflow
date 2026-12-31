package workflow

import (
	"fmt"
	"time"

	"github.com/ubgo/workflow/journal"
)

// tooLate reports whether r's next try would start past its policy's Until,
// and the failure the call then ends with: never a definite no.
func (p *pass) tooLate(r *journal.Record, policy RetryPolicy, now time.Time) (*journal.SavedError, bool) {
	if !policy.untilPassed(r.Started, now) {
		return nil, false
	}
	cut, last := r.Status == journal.StatusRunning, r.Err
	switch {
	case cut:
		r.Tries++ // it ran
	case r.Status == journal.StatusSnooze:
		last = p.save(Snooze(0)) // a snooze is not kept in r.Err, which is an earlier try's
	}
	return p.codes.tooLateError("call", cut, last), true
}

// snoozeEnd is the call's final failure when a snooze does not fit (it
// snoozed the most a call may, or would wake past its policy's Until), nil
// when it does. try decides it before the After runs (4.6).
func snoozeEnd(r journal.Record, policy RetryPolicy, now time.Time, d time.Duration) error {
	if r.Snoozes >= maxSnoozes {
		return snoozeLimit(fmt.Sprintf("the call snoozed %d times, the most a call may", r.Snoozes))
	}
	if policy.Until > 0 && !now.Add(d).Before(r.Started.Add(policy.Until)) {
		return snoozeLimit(fmt.Sprintf("the call asked to snooze past its policy's Until after %d snoozes", r.Snoozes))
	}
	return nil
}

// verdict is what the core reads from a failed try's error, once, before the
// After runs; nothing later reads the live error.
type verdict struct {
	err      error               // the try's error, or the plain one that stands in for it
	saved    *journal.SavedError // err as it is saved
	snooze   time.Duration       // with snoozed: the snooze fits, and the call waits this long, uncounted
	snoozed  bool
	limit    bool      // a snooze that did not fit: the call fails, and the try is no failed try of its own
	final    bool      // no try follows
	wakeAt   time.Time // when the next try is due, unless final
	definite bool      // the record's Definite after this try (isDefiniteNo)
}

// judge reads a failed try's error under readSafely.
func (p *pass) judge(r journal.Record, policy RetryPolicy, now time.Time, terr error) verdict {
	v, _ := readSafely(terr, "in the call's error", func(err error, plain bool) verdict {
		if plain {
			policy.DelayFor = nil // it may be what panicked
		}
		return p.verdictOf(r, policy, now, err)
	})
	return v
}

func (p *pass) verdictOf(r journal.Record, policy RetryPolicy, now time.Time, err error) verdict {
	v := verdict{err: err}
	if d, ok := snoozeDelay(err); ok { // decided before the After, so it sees what the core saves (4.6)
		end := snoozeEnd(r, policy, now, d)
		if end == nil {
			v.snooze, v.snoozed, v.saved = d, true, p.save(err)
			return v
		}
		v.err, v.limit, v.final = end, true, true
	}
	if !v.final {
		first := r.Started
		if first.IsZero() {
			first = now
		}
		var again bool
		v.wakeAt, again = policy.nextTry(r.Tries+1, first, now, v.err)
		v.final = !again
	}
	v.saved, v.definite = p.save(v.err), isDefiniteNo(v.err, v.final)
	return v
}

// failedTry saves a failed try as judge read it: due again under the policy,
// snoozed, or failed.
func (p *pass) failedTry(sc *scope, r journal.Record, policy RetryPolicy, v verdict, now time.Time) error {
	if v.snoozed {
		r.Snoozes++
		r.Status, r.WakeAt = journal.StatusSnooze, now.Add(v.snooze)
		if err := p.put(r); err != nil {
			return err
		}
		return p.park(sc, backoff(r, policy))
	}
	r.Tries++
	if r.Started.IsZero() {
		r.Started = now
	}
	if !v.limit {
		e := *v.saved
		e.Try, e.At = r.Tries, now
		r.TryErrs = append(append([]journal.SavedError{}, r.TryErrs...), e)
		if n := len(r.TryErrs); n > journal.MaxTryErrs {
			r.TryErrs = r.TryErrs[n-journal.MaxTryErrs:]
		}
	}
	if !v.final {
		r.Status = journal.StatusRetry
		r.WakeAt = v.wakeAt
		r.Err = v.saved
		r.Definite = v.definite
		if err := p.put(r); err != nil {
			return err
		}
		return p.park(sc, backoff(r, policy))
	}
	return p.failSaved(r, v.saved, v.definite)
}

// isDefiniteNo is the one place that decides whether a failed try leaves its call a
// definite no (4.8, "Only the action's own answer decides"): a try that was
// never sent is definite, and a call that failed for good is definite when the
// action marked its answer Permanent. Host code never decides it: hooks are
// watch-only (4.2).
func isDefiniteNo(terr error, final bool) bool {
	if final {
		return isDefinite(terr)
	}
	return isUnsent(terr)
}

// fail saves a call's final failure and returns it as every later pass will.
func (p *pass) fail(r journal.Record, cause error) error {
	var no bool
	saved, _ := readSafely(cause, "in the call's error", func(err error, _ bool) *journal.SavedError {
		no = isDefiniteNo(err, true)
		return p.save(err)
	})
	return p.failSaved(r, saved, no)
}

// failSaved saves a call's final failure in its saved form.
func (p *pass) failSaved(r journal.Record, saved *journal.SavedError, definite bool) error {
	now, err := p.clock()
	if err != nil {
		return err
	}
	r.Status, r.WakeAt, r.Ended = journal.StatusFailed, time.Time{}, now
	r.Definite, r.Err = definite, saved
	if err := p.put(r); err != nil {
		return err
	}
	return p.callError(r)
}

// backoff is what a call between tries waits for.
func backoff(r journal.Record, policy RetryPolicy) journal.Waiting {
	return journal.Waiting{Kind: r.Kind, Key: r.Key, Until: r.WakeAt, Try: r.Tries + 1, Tries: policy.Attempts}
}
