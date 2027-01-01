package workflow

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/journal"
)

// ending is what a pass keeps for its end, and decides how it ended: with a
// result, failed, waiting, continued as new, given back, or stopped as changed.
//
// The pass's lock (pass.mu) guards every field but began, which is set before
// the body's goroutine starts; the pass also reads next without the lock, once
// that goroutine is over. finish and decide take the lock; what decide calls runs
// with it held.
type ending struct {
	p        *pass
	began    bool              // the body was started
	parked   int               // goroutines that parked
	waits    []journal.Waiting // what they wait for
	wakeAt   time.Time         // the earliest end of one of those waits
	next     *journal.Continue // the run continues as new
	progress []byte            // the last value of Progress
	unmade   bool              // a call was refused, since it is not what an earlier attempt gave back
}

// park (p.mu held) counts a goroutine that parked, and what it waits for.
func (e *ending) park(ws []journal.Waiting) {
	e.parked++
	for _, w := range ws {
		e.waits = append(e.waits, w)
		if !w.Until.IsZero() && (e.wakeAt.IsZero() || w.Until.Before(e.wakeAt)) {
			e.wakeAt = w.Until
		}
	}
}

// refused is the result of a pass that never started its body.
func (e *ending) refused(err error) journal.PassResult {
	e.p.setFault(err)
	return e.finish(bodyEnd{})
}

// lateJob is the result of a plain job whose next try would start past its
// policy's Until: it does not start, and the job fails, never as a definite no.
func (e *ending) lateJob() journal.PassResult {
	p := e.p
	saved := p.codes.tooLateError("job", p.run.BodyCut, p.run.BodyErr)
	return journal.PassResult{End: journal.PassFailed, Err: errorFromSaved(p.codes, StatusFailed, saved), Saved: saved,
		BodyTries: p.run.BodyTries, BodySnoozes: p.run.BodySnoozes}
}

// bodyEnd is how the body left: with a result or an error, by a panic (which is
// also returned), or none of these, when it parked or was abandoned.
type bodyEnd struct {
	out      []byte
	err      error
	returned bool
	panicked bool
}

// finish says how the pass ended. Host code that panics while it does (the
// codec sealing the output) gives the run back like a panic before it.
func (e *ending) finish(end bodyEnd) journal.PassResult {
	p := e.p
	out := e.decide(end)
	if _, said := out.Err.(hookPanic); p.hooked.Load() != nil && !said {
		out = e.decide(end)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	out.Began = e.began && !(e.unmade && !p.history.hasWork()) // stopped at its first call or key: it sent nothing
	if out.Began && p.flowCall == "" {                         // a plain job's: exactly one of the two, however the pass ended
		out.BodyKeyed = p.body.read.Load()
		out.BodyUnsure = !out.BodyKeyed
	}
	return out
}

// decide says how the pass ended (p.mu held throughout). The first that holds
// wins: a fault, whatever the body made of it; a history the code did not
// follow; a park; what the body returned.
func (e *ending) decide(end bodyEnd) journal.PassResult {
	p := e.p
	p.mu.Lock()
	defer p.mu.Unlock()
	out := journal.PassResult{Reached: slices.Clone(p.history.order), Progress: e.progress}
	if p.flowCall == "" {
		out.BodyTries, out.BodySnoozes = p.run.BodyTries, p.run.BodySnoozes
	}
	if e.progress != nil {
		out.ProgressCodec = p.codec.Name()
	}
	fault := p.fault.Load()
	if hp := p.hooked.Load(); hp != nil { // host code panicked: the run is given back, whatever the body did
		var hostErr error = *hp
		fault = &hostErr
	}
	if ie := p.interrupted(); ie != nil && fault == nil && (!end.returned || end.err != nil || p.crew.leftAfter > 0) {
		fault = &ie // the body stopped because its ctx did, or a branch was left at work whose calls are not made yet
	}
	if fault != nil {
		return e.stoppedAt(out, *fault)
	}
	switch {
	case e.parked > 0 && !p.history.isAllReached() && !p.crew.abandoned:
		return e.endedAs(out, journal.PassChanged, e.unreached("parked", end))
	case e.parked > 0 && !end.panicked: // one in a defer, after the park or a ContinueAsNew, fails the run
		return e.waiting(out)
	case !end.returned && e.next == nil:
		if p.flowCall == "" {
			out.BodyTries++
		}
		return e.endedAs(out, journal.PassFailed, errors.New("workflow: the flow's body ended its own goroutine"))
	case !p.history.isAllReached():
		return e.endedAs(out, journal.PassChanged, e.unreached("returned", end))
	case e.next != nil && !end.panicked:
		if err := p.checkAllOwedMade(); err != nil {
			return e.endedAs(out, journal.PassChanged, err)
		}
		out.End, out.Continue, out.Unread = journal.PassContinued, e.next, p.crew.unread()
		return out
	case end.err != nil && p.flowCall == "":
		return e.jobFailed(out, end.err)
	case end.err != nil:
		return e.flowFailed(out, end.err)
	}
	return e.returned(out, end.out)
}

// unreached is the error of a body that parked or returned before it came to each saved call
// (p.mu held). When it failed by itself, the code may be the same and its data wrong, so what it
// said is told too, as text: a mark of that error says nothing of the run.
func (e *ending) unreached(how string, end bodyEnd) error {
	failed := end.panicked || end.err != nil && e.parked == 0 && e.next == nil
	if !failed {
		return e.p.history.unreachedError("the flow " + how + " while")
	}
	how = "returned an error"
	if end.panicked {
		how = "panicked"
	}
	said, _ := readSafely(end.err, "in the flow's error", func(err error, _ bool) string { return err.Error() })
	return fmt.Errorf("%w; look first at what the flow said: %s", e.p.history.unreachedError("the flow "+how+" while"), said)
}

// waiting is the end of a pass that parked (p.mu held).
func (e *ending) waiting(out journal.PassResult) journal.PassResult {
	p := e.p
	out.End, out.WakeAt, out.Waiting = journal.PassWaiting, e.wakeAt, slices.Clone(e.waits) // a branch left behind may still add to its own
	if p.req.Replay {
		return out
	}
	between := e.betweenTries()
	if !p.crew.abandoned {
		if len(between) > 0 { // nobody would make its next try: give the run back, and say so
			return e.endedAs(out, journal.PassLost, fmt.Errorf("workflow: a fault of the library: the run would wait and forget the next try of its call %s", between[0].Key))
		}
		return out
	}
	now, err := e.now()
	if err != nil {
		return e.endedAs(out, journal.PassLost, storeError{fmt.Errorf("reading the clock: %w", err)})
	}
	back := p.history.comesBack(now)
	out.WakeAt = earlier(out.WakeAt, back)
	for _, r := range between {
		w := backoff(r, RetryPolicy{}) // the pass did not come to the call, so its policy is not known
		if !w.Until.After(now) {
			w.Until = back
		}
		out.WakeAt = earlier(out.WakeAt, w.Until)
		out.Waiting = append(out.Waiting, w)
	}
	return out
}

// betweenTries is the saved calls that wait for their next try and that no goroutine of the pass
// parked on, in the order they were made (p.mu held).
func (e *ending) betweenTries() []journal.Record {
	parkedOn := map[string]bool{}
	for _, w := range e.waits {
		parkedOn[w.Key] = true
	}
	var out []journal.Record
	for _, r := range e.p.history.recs {
		if (r.Status == journal.StatusRetry || r.Status == journal.StatusSnooze) && !parkedOn[r.Key] {
			out = append(out, r)
		}
	}
	slices.SortFunc(out, func(a, b journal.Record) int {
		return cmp.Or(cmp.Compare(a.Seq, b.Seq), strings.Compare(a.Key, b.Key))
	})
	return out
}

// now is the host's time at the end of a pass. It may run with p.mu held and stops nothing.
func (e *ending) now() (time.Time, error) {
	if req := e.p.req; req.Clock != nil && !req.Replay {
		return req.Clock(e.p.store)
	}
	return e.p.req.Now, nil
}

// endedAs is the end of a pass with an error.
func (e *ending) endedAs(out journal.PassResult, as journal.PassEnd, err error) journal.PassResult {
	out.Saved, err = e.p.saveAny(err, "in the run's error")
	out.End, out.Err = as, err
	return out
}

// stoppedAt is the end of a pass that stopped at a fault (p.mu held).
func (e *ending) stoppedAt(out journal.PassResult, fault error) journal.PassResult {
	p := e.p
	res, _ := readSafely(fault, "in the run's error", func(err error, _ bool) journal.PassResult {
		res := out
		res.End = classify(err)
		if res.End == journal.PassFailed && p.flowCall != "" {
			res.Anchor = e.anchor(err)
		}
		if res.End == journal.PassFailed && p.flowCall == "" && e.began {
			res.BodyTries++
		}
		if res.End == journal.PassLost { // asked only here: whoever waits for calls in flight needs no answer to it
			res.NeedsKey = missingKeys(err)
		}
		res.Err, res.Saved = err, p.save(err)
		return res
	})
	return res
}

// flowFailed is the end of a flow whose body returned an error, which is read
// only under readSafely (p.mu held).
func (e *ending) flowFailed(out journal.PassResult, err error) journal.PassResult {
	p := e.p
	res, _ := readSafely(err, "in the flow's error", func(err error, _ bool) journal.PassResult {
		res := out
		res.Anchor = e.anchor(err)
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
func (e *ending) returned(out journal.PassResult, plain []byte) journal.PassResult {
	p := e.p
	if err := p.checkAllOwedMade(); err != nil {
		return e.endedAs(out, journal.PassChanged, err)
	}
	b, err := p.seal("", journal.PayloadOutput, plain, 0)
	if err != nil {
		switch ie := p.interrupted(); {
		case ie != nil:
			return e.endedAs(out, classifyFault(ie), ie)
		case p.flowCall == "": // the job's work is done, and its result is not kept
			return e.jobFailed(out, unsealedError(err.Error()))
		case isGiveBack(err): // every call is saved: the next pass only returns again
			return e.endedAs(out, journal.PassLost, err)
		}
		return e.endedAs(out, journal.PassFailed, unsealedError(err.Error()))
	}
	out.End, out.Unread = journal.PassDone, p.crew.unread()
	out.Output = b
	out.Codec = p.codec.Name()
	out.Writer = p.writer
	return out
}

// jobFailed applies JobRetry to a body that saved nothing that runs or waits.
// The body's error is read only under readSafely, after the store's clock.
func (e *ending) jobFailed(out journal.PassResult, err error) journal.PassResult {
	p := e.p
	now, cerr := e.now()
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
		return e.jobVerdict(out, err, policy, first, now)
	})
	return res
}

// jobVerdict applies the job's policy to its body's error.
func (e *ending) jobVerdict(out journal.PassResult, err error, policy RetryPolicy, first, now time.Time) journal.PassResult {
	p := e.p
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
	out.End, out.BodyDefinite = journal.PassFailed, isDefinite(err) && !p.body.several.Load()
	return out
}

// anchor is the call an operator resets a failed run from: the failed call
// the error wraps, the earliest of several, else the last one that failed
// (p.mu held).
func (e *ending) anchor(err error) string {
	var last, wrapped journal.Record
	for _, r := range e.p.history.recs {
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
