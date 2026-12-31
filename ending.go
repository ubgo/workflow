package workflow

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/journal"
)

// refused is the result of a pass that never started its body.
func (p *pass) refused(err error) journal.PassResult {
	p.setFault(err)
	return p.finish(bodyEnd{})
}

// lateJob is the result of a plain job whose next try would start past its
// policy's Until: it does not start, and the job fails, never as a definite no.
func (p *pass) lateJob() journal.PassResult {
	saved := p.codes.tooLateError("job", p.run.BodyCut, p.run.BodyErr)
	return journal.PassResult{End: journal.PassFailed, Err: errorFromSaved(p.codes, StatusFailed, saved), Saved: saved,
		BodyTries: p.run.BodyTries, BodySnoozes: p.run.BodySnoozes}
}

type bodyEnd struct {
	out      []byte
	err      error
	returned bool
	panicked bool
}

// finish says how the pass ended. Host code that panics while it does (the
// codec sealing the output) gives the run back like a panic before it.
func (p *pass) finish(end bodyEnd) journal.PassResult {
	out := p.ending(end)
	if _, said := out.Err.(hookPanic); p.hooked.Load() != nil && !said {
		out = p.ending(end)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out.Began = p.began && !(p.unmade && !p.ranAny()) // stopped at its first call or key: it sent nothing
	if out.Began && p.flowCall == "" {                // a plain job's: exactly one of the two, however the pass ended
		out.BodyKeyed = p.body.read.Load()
		out.BodyUnsure = !out.BodyKeyed
	}
	return out
}

// ranAny reports whether a call that runs or waits is saved (p.mu held).
func (p *pass) ranAny() bool {
	for _, r := range p.recs {
		if r.RunsOrWaits() {
			return true
		}
	}
	return false
}

// ending decides how the pass ended (p.mu held throughout). The first that holds
// wins: a fault, whatever the body made of it; a history the code did not
// follow; a park; what the body returned.
func (p *pass) ending(end bodyEnd) journal.PassResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := journal.PassResult{Reached: slices.Clone(p.order), Progress: p.progress}
	fault := p.fault.Load()
	if hp := p.hooked.Load(); hp != nil { // host code panicked: the run is given back, whatever the body did
		var e error = *hp
		fault = &e
	}
	if ie := p.interrupted(); ie != nil && fault == nil && (!end.returned || end.err != nil) {
		fault = &ie // the body stopped because its ctx did
	}
	if fault != nil {
		return p.stoppedAt(out, *fault)
	}
	switch {
	case p.parked > 0 && len(p.pending) > 0 && !p.abandoned:
		return p.endedAs(out, journal.PassChanged, p.unreachedError("the flow parked while"))
	case p.parked > 0 && !end.panicked: // one in a defer, after the park or a ContinueAsNew, fails the run
		out.End, out.WakeAt, out.Waiting = journal.PassWaiting, p.wakeAt, p.waits
		return out
	case !end.returned && p.next == nil:
		return p.endedAs(out, journal.PassFailed, errors.New("workflow: the flow's body ended its own goroutine"))
	case len(p.pending) > 0:
		return p.endedAs(out, journal.PassChanged, p.unreachedError("the flow returned while"))
	case p.next != nil && !end.panicked:
		if err := p.checkAllOwedMade(); err != nil {
			return p.endedAs(out, journal.PassChanged, err)
		}
		out.End, out.Continue = journal.PassContinued, p.next
		return out
	case end.err != nil && p.flowCall == "":
		return p.jobFailed(out, end.err)
	case end.err != nil:
		return p.flowFailed(out, end.err)
	}
	return p.returned(out, end.out)
}

// endedAs is the end of a pass with an error.
func (p *pass) endedAs(out journal.PassResult, as journal.PassEnd, err error) journal.PassResult {
	out.Saved, err = p.saveAny(err, "in the run's error")
	out.End, out.Err = as, err
	return out
}

// stoppedAt is the end of a pass that stopped at a fault (p.mu held).
func (p *pass) stoppedAt(out journal.PassResult, fault error) journal.PassResult {
	res, _ := readSafely(fault, "in the run's error", func(err error, _ bool) journal.PassResult {
		res := out
		res.End = faultEnd(err)
		if res.End == journal.PassFailed && p.flowCall != "" {
			res.Anchor = p.anchor(err)
		}
		if res.End == journal.PassLost {
			res.NeedsKey = missingKeys(err)
		}
		res.Err, res.Saved = err, p.save(err)
		return res
	})
	return res
}

// flowFailed is the end of a flow whose body returned an error, which is read
// only under readSafely (p.mu held).
func (p *pass) flowFailed(out journal.PassResult, err error) journal.PassResult {
	res, _ := readSafely(err, "in the flow's error", func(err error, _ bool) journal.PassResult {
		res := out
		res.Anchor = p.anchor(err)
		if res.Anchor != "" && !wrapsCall(err, res.Anchor) {
			err = fmt.Errorf("%w (this error wraps no failed call, so a reset starts from the last one that failed, %s; wrap a call's error with %%w)", err, res.Anchor)
		}
		res.End, res.Err, res.Saved = journal.PassFailed, err, p.save(err)
		return res
	})
	return res
}

// returned is the end of a body that returned its result, plain (p.mu held).
// What is still owed is asked first: a run that forgot it does not end, whatever
// the codec says of the result.
func (p *pass) returned(out journal.PassResult, plain []byte) journal.PassResult {
	if err := p.checkAllOwedMade(); err != nil {
		return p.endedAs(out, journal.PassChanged, err)
	}
	b, err := p.seal("", journal.PayloadOutput, plain, 0)
	if err != nil {
		switch ie := p.interrupted(); {
		case ie != nil:
			return p.endedAs(out, faultEnd(ie), ie)
		case p.flowCall == "": // the job's work is done, and its result is not kept
			return p.jobFailed(out, unsealedError(err))
		case isGiveBack(err): // every call is saved: the next pass only returns again
			return p.endedAs(out, journal.PassLost, err)
		}
		return p.endedAs(out, journal.PassFailed, err)
	}
	out.End = journal.PassDone
	out.Output = b
	out.Codec = p.codec.Name()
	out.Writer = p.writer
	return out
}

// unsealedError is a result the codec could not take: the work ran, and nobody
// has its answer. Whatever the codec said of it, it is neither permanent nor a
// definite no.
func unsealedError(err error) error {
	return errors.New("the call ran and its result could not be sealed: " + err.Error())
}

// givesBack reports whether a pass that stopped at this fault gives its run
// back, so it waits for its calls in flight. A lost lease does not wait.
func givesBack(fault error) bool {
	back, _ := readSafely(fault, "in the run's error", func(err error, _ bool) bool {
		return faultEnd(err) == journal.PassLost && !errors.Is(err, journal.ErrLeaseLost)
	})
	return back
}

// faultEnd is how a pass that stopped at a fault ends.
func faultEnd(err error) journal.PassEnd {
	var ie interruption
	var se storeError
	var re *journal.ReplayEnd
	switch {
	case errors.As(err, &ie) && errors.Is(ie.cause, ErrCancelled):
		return journal.PassCancelled
	case errors.As(err, &ie), errors.As(err, &se), isGiveBack(err), errors.Is(err, journal.ErrLeaseLost), errors.As(err, new(hookPanic)):
		return journal.PassLost // nothing is settled: the run comes back
	case errors.As(err, &re):
		return journal.PassReplayed
	case errors.Is(err, ErrChanged):
		return journal.PassChanged
	}
	return journal.PassFailed
}

// jobFailed applies JobRetry to a body that saved nothing that runs or waits.
// The body's error is read only under readSafely, after the store's clock.
func (p *pass) jobFailed(out journal.PassResult, err error) journal.PassResult {
	out.BodyTries, out.BodySnoozes = p.run.BodyTries, p.run.BodySnoozes
	now, cerr := p.req.Now, error(nil)
	if p.req.Clock != nil && !p.req.Replay {
		now, cerr = p.req.Clock(p.store)
	}
	if cerr != nil {
		out.Saved, _ = p.saveAny(err, "in the job's error")
		out.End, out.Err = journal.PassLost, storeError{cerr}
		return out
	}
	first := p.run.BodyStarted
	if first.IsZero() {
		first = p.req.Now
	}
	res, _ := readSafely(err, "in the job's error", func(err error, plain bool) journal.PassResult {
		policy := p.job
		if plain {
			policy.DelayFor = nil // it may be what panicked
		}
		return p.jobVerdict(out, err, policy, first, now)
	})
	return res
}

// jobVerdict applies the job's policy to its body's error.
func (p *pass) jobVerdict(out journal.PassResult, err error, policy RetryPolicy, first, now time.Time) journal.PassResult {
	out.Err, out.Saved = err, p.save(err)
	if d, ok := snoozeDelay(err); ok {
		at := now.Add(d)
		if out.BodySnoozes < maxSnoozes && (policy.Until <= 0 || at.Before(first.Add(policy.Until))) {
			out.BodySnoozes++
			out.End, out.WakeAt = journal.PassAgain, at
			return out
		}
		err = fmt.Errorf("workflow: the job snoozed %d times, the most a job may", out.BodySnoozes)
		if out.BodySnoozes < maxSnoozes {
			err = fmt.Errorf("workflow: the job asked to snooze past its policy's Until after %d snoozes", out.BodySnoozes)
		}
		out.End, out.Err, out.Saved = journal.PassFailed, err, p.save(err)
		return out
	}
	out.BodyTries++
	if at, ok := policy.nextTry(out.BodyTries, first, now, err); ok {
		out.End, out.WakeAt = journal.PassAgain, at
		return out
	}
	out.End, out.BodyDefinite = journal.PassFailed, isDefinite(err)
	return out
}

// anchor is the call an operator resets a failed run from: the failed call
// the error wraps, the earliest of several, else the last one that failed
// (p.mu held).
func (p *pass) anchor(err error) string {
	var last, wrapped journal.Record
	for _, r := range p.recs {
		if r.Status != journal.StatusFailed {
			continue
		}
		if wrapsCall(err, r.Key) && (wrapped.Key == "" || r.Seq < wrapped.Seq) {
			wrapped = r
		}
		if r.Seq > last.Seq || last.Key == "" || r.Seq == last.Seq && strings.Compare(r.Key, last.Key) > 0 {
			last = r
		}
	}
	if wrapped.Key != "" {
		return wrapped.Key
	}
	return last.Key
}

// wrapsCall reports whether err wraps this run's failed call key.
func wrapsCall(err error, key string) bool {
	switch x := err.(type) {
	case nil:
		return false
	case *CallError:
		return x.call == key // what it wraps is a child's, whose keys are its own
	case interface{ Unwrap() []error }:
		return slices.ContainsFunc(x.Unwrap(), func(e error) bool { return wrapsCall(e, key) })
	case interface{ Unwrap() error }:
		return wrapsCall(x.Unwrap(), key)
	}
	return false
}
