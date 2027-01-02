package workflow

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// try runs one try of a call and saves how it went. The call is in flight until
// that is saved: a pass that is being stopped waits for it, so what ran is not
// made again.
//
// The order is the rule: the Befores, the save that the try runs, the action,
// the After, the save of how it ended. A worker that dies anywhere in it leaves
// a record that says whether the action may have acted.
func try[T any](ctx Ctx, sc *scope, r journal.Record, w work[T]) (T, error) {
	var zero T
	p := sc.p
	release, err := p.enterCall()
	if err != nil {
		return zero, err
	}
	defer release()
	t := p.newAttempt(ctx, sc, r, w.retry)
	defer t.runAftersOnUnwind()
	if err := t.start(); err != nil {
		return zero, err
	}
	t.running = true
	t.call.used.Store(false) // a Before may have read the key
	v, terr := runTry(t.ctx, sc, w)
	t.running = false
	t.used = t.call.used.Load() // before the After, which may read the key too
	older := t.r
	t.r.KeyUse = keyUseAfter(older, true)
	if !t.used {
		t.unread = keyUseAfter(older, false)
	}
	if terr != nil {
		return zero, t.failed(terr)
	}
	if err := saveResult(t, v, w.timeout); err != nil {
		return zero, err
	}
	kept, err := savedResult[T](p, t.r)
	if probe := seal.ProbeOf(p.base); probe != nil && err == nil {
		if field, lost := seal.Lost(v, kept); lost {
			probe.Lossy(t.r.Key, field, v, kept)
		}
	}
	return kept, err
}

// attempt is one try on its way from the Befores to the save of how it ended.
// Its Afters run exactly once whatever ends it but the death of the process, before its
// end is saved or the run parks.
type attempt struct {
	p       *pass
	sc      *scope
	r       journal.Record
	policy  RetryPolicy
	info    CallInfo
	call    *callState
	used    bool            // the action used its key, or may have
	unread  journal.KeyUse  // what KeyUse is when it did not, and said a definite no
	ctx     context.Context // the action's, with the values of the Befores
	watched bool            // the Afters ran
	running bool            // the action is running: if the try unwinds now, the action ended its goroutine
	own     error           // what the try failed with
}

// newAttempt runs the Befores: before the try is marked running, and
// watch-only like the Afters, so neither changes what the try does or how it is
// saved.
func (p *pass) newAttempt(ctx Ctx, sc *scope, r journal.Record, policy RetryPolicy) *attempt {
	key := runCallKey(p.run.Instance, r.ID, r.Attempt)
	if r.Kind == journal.KindDo {
		key = journal.WithDecline(r.Request, p.run.Declines[r.Request])
	}
	t := &attempt{p: p, sc: sc, r: r, policy: policy, call: p.callState(key),
		info: CallInfo{Run: p.req.Run, Pass: p.req.Pass, Key: r.Key, Kind: r.Kind, Action: r.Action, Try: r.Tries}}
	t.ctx = p.before(callCtx{Context: ctx, cs: t.call}, t.info)
	return t
}

// runAfters runs the Afters with the try's error as it is saved, unless they ran. isSnoozed is
// the verdict: the call runs again after a snooze.
func (t *attempt) runAfters(saved *journal.SavedError, isSnoozed bool) {
	if !t.watched {
		t.watched = true
		t.p.after(t.ctx, t.info, saved, isSnoozed)
	}
}

// runLastAfters is runAfters for the try that ends its call. The After hears of the call
// what the flow will: a no that does not speak for every try is no permanent one.
func (t *attempt) runLastAfters(saved *journal.SavedError, definite bool) {
	r := t.r
	r.Status, r.Definite, r.Err = journal.StatusFailed, definite, saved
	if r.IsPartial() {
		e := *saved
		e.Code = journal.AsPartial(e.Code)
		saved = &e
	}
	t.runAfters(saved, false)
}

// runAftersFor is runAfters for an error that is not saved with the call.
func (t *attempt) runAftersFor(err error) {
	if !t.watched {
		saved, _ := t.p.saveAny(err, "in the try's error")
		isSnoozed, _ := readSafely(err, "in the try's error", func(err error, _ bool) bool { _, ok := snoozeDelay(err); return ok })
		t.runAfters(saved, isSnoozed)
	}
}

// runAftersOnUnwind is deferred: a try that unwound past every end of its own (a store
// error halted it) still runs its Afters, once.
func (t *attempt) runAftersOnUnwind() {
	if t.watched {
		return
	}
	switch {
	case t.running:
		t.runAftersFor(errOwnGoroutine)
	case t.own != nil:
		t.runAftersFor(t.own)
	default:
		t.runAftersFor(t.p.stopCause(nil))
	}
}

// start saves that the action runs, after everything that can still keep it
// from running: a panic of host code, a stop of the pass, a clock that fails, a
// policy whose Until has passed. Nothing runs before that save, and nothing
// after it when the save took longer than the lease had: another worker may
// have the run by then.
func (t *attempt) start() error {
	p := t.p
	if hp := p.hooked.Load(); hp != nil {
		t.runAftersFor(*hp)
		return p.halt(*hp)
	}
	if err := t.checkLease(); err != nil { // the Befores took longer than the lease had: nothing is saved
		return err
	}
	if ie := p.interrupted(); ie != nil || p.fault.Load() != nil { // the pass was stopped, or lost its run, while the Befores ran: nothing runs
		t.runAftersFor(p.stopCause(ie))
		return p.halt(ie)
	}
	// The call's clocks start once the Befores returned: a Before may block
	// (a person asked at a prompt), and that time counts against neither the
	// call's Timeout (runTry starts it) nor its retry window.
	start, err := p.clock()
	if err != nil {
		t.runAftersFor(err)
		return err
	}
	if saved, no, over := p.tooLate(&t.r, t.policy, start); over { // the Befores blocked past Until
		t.runLastAfters(saved, no)
		return p.failSaved(t.r, saved, no)
	}
	was := t.recordBefore()
	if t.r.Started.IsZero() {
		t.r.Started = start
	}
	t.r.Unsure = t.r.Unsure || mayHaveActed(t.r) // reads the Status of the try before, so it comes before the next line
	t.r.Status, t.r.WakeAt, t.r.Definite = journal.StatusRunning, time.Time{}, false
	if err := p.put(t.r); err != nil {
		t.runAftersFor(err)
		return err
	}
	err = p.judgeLease() // asked once: what it says decides the action and the record alike
	if err == nil {
		return nil
	}
	if p.hooked.Load() == nil {
		// Nothing ran, so the record goes back to what it was: left as it is, the
		// next pass takes the action for one that may have acted. The store refuses
		// this once another worker has the run, which has then read the record
		// already; that, or a store that is away, leaves it as a crash here would.
		_ = p.req.Journal.Put(p.store, p.req.Run, p.req.Lease, was)
	}
	t.runAftersFor(err)
	return p.halt(err)
}

// recordBefore is the call's record without this try: the saved one, or for a call that
// has none a retry that is due and whose last outcome is a definite nothing.
func (t *attempt) recordBefore() journal.Record {
	t.p.mu.Lock()
	was, made := t.p.history.recs[t.r.Key]
	t.p.mu.Unlock()
	if made {
		return was
	}
	was = t.r
	was.Status, was.Definite = journal.StatusRetry, true
	if was.Codec == "" {
		was.Codec = t.p.codec.Name()
	}
	return was
}

// checkLease stops the try when the pass has no lease any more.
func (t *attempt) checkLease() error {
	err := t.p.judgeLease()
	if err == nil {
		return nil
	}
	t.runAftersFor(err)
	return t.p.halt(err)
}

// failed ends a try that failed: its error is read once, before the After
// (judge), so the After sees what is saved and nothing later reads the
// live error again. A pass that is stopping saves nothing of it, and does
// not ask the clock; when the clock fails, the try unwinds, and its After
// still gets its own error.
func (t *attempt) failed(terr error) error {
	p := t.p
	t.own = terr
	if ie := p.interrupted(); ie != nil {
		t.runAftersFor(terr)
		return p.halt(ie)
	}
	now, err := p.clock()
	if err != nil {
		t.runAftersFor(terr)
		return err
	}
	r := t.r
	r.KeyUse = t.unread // "" when it read the key: a no then speaks for every try under it
	v := p.judge(r, t.policy, now, terr)
	if v.definite {
		t.r.KeyUse = r.KeyUse
	}
	if v.final {
		t.runLastAfters(v.saved, v.definite)
	} else {
		t.runAfters(v.saved, v.snoozed)
	}
	if ie := p.interrupted(); ie != nil { // stopped while the After ran: the record stays running, and the call runs again under its key
		return p.halt(ie)
	}
	return p.failedTry(t.sc, t.r, t.policy, v, now)
}

// besideOlderWork is the error of a call that ended on a definite no. An attempt
// before a reset may have done the same call: then the no is not the whole truth, and
// the flow that hears it must not take the work for undone.
func (p *pass) besideOlderWork(r journal.Record, no *journal.SavedError) *journal.SavedError {
	but := p.olderWork(r, false)
	if but == "" {
		return no
	}
	e := *no
	e.Code = journal.AsPartial(e.Code)
	e.Msg += "; but an earlier attempt" + but
	return &e
}

// olderWork says what an earlier attempt did, or may have, in the place of call r, which
// ended on a definite no, or whose child ended partial; "" when nothing stands beside
// that. Only a no under the key that the attempt sent, with its action, settles what got
// no answer then: a request that went out with no key is settled by none. The same call
// with another input is another request, and a no to it says nothing of the first. With
// NextKey a person has chosen that, and Begun.Stood does not hold a call that had a key. One
// that had none stays in it, also after an undo, and the words say that the undo began. byChild
// says that a child of r answered: it does so for all that it ever did.
func (p *pass) olderWork(r journal.Record, byChild bool) string {
	settles := r.Keyed && r.SpeaksForKey()
	r.Request = cmp.Or(r.Request, r.Meant)
	var itself, other *journal.StoodCall // the same request, and another one at its place
	for i, s := range p.run.Stood {
		same := s.Request == r.Request && (r.Request != "" || s.Key == r.Key)
		found := &other
		if same {
			found = &itself
		}
		switch {
		case same && (byChild || settles && !s.Done && !s.NoKey && s.Action == r.Action):
			continue
		case !same && (s.Key != r.Key || s.Request != "" && p.isAnswered(s)):
			continue
		}
		if *found == nil || s.Done && !(*found).Done {
			*found = &p.run.Stood[i]
		}
	}
	switch {
	case itself != nil && other != nil:
		return howItStood(r, itself) + ", and one" + howItStood(r, other)
	case itself != nil || other != nil:
		return howItStood(r, cmp.Or(itself, other))
	case p.run.StoodPruned:
		return ", whose history was deleted, may have done it"
	}
	return ""
}

// howItStood says what an earlier attempt did in the place of call r: the words after "an
// earlier attempt".
func howItStood(r journal.Record, found *journal.StoodCall) string {
	how := ""
	switch {
	case r.Request == "" && r.Kind != journal.KindRun: // it had no input to compare
	case found.Request != r.Request:
		how = " with another input"
	case r.Keyed && found.NoKey:
		how = " with no key"
	case r.Keyed:
		how = " under the same key"
	}
	if r.Kind == journal.KindDo && found.Action != r.Action {
		how += " with action " + found.Action
	}
	since := ""
	switch found.Doubt {
	case journal.DoubtUndo:
		since = "; an undo of that began since (undo.Plan says what came of it)"
	case journal.DoubtRefund:
		since = "; that may have been given back since"
	}
	switch {
	case found.Done:
		return " did it" + how + since
	case r.Kind == journal.KindCall: // its child ended, and not on a plain no
		return " started it" + how + ", and work of that run stands or may" + since
	}
	return " sent it" + how + " and got no answer" + since
}

// isAnswered reports whether a call of this attempt made the request of s, at whichever place,
// and answers for s. One that only looked, or did not read its key, does not. Nor does another
// action, whose provider never saw what s sent, or any answer to a key when s went out with none.
func (p *pass) isAnswered(s journal.StoodCall) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range p.history.recs {
		if r.Request == s.Request && r.SpeaksForKey() && (r.Kind != journal.KindDo || r.Action == s.Action && !s.NoKey) {
			return true
		}
	}
	return false
}

// saveResult saves the call as done with v, the After before the save. A
// result nobody can keep is a failure of the call, never as a definite no,
// since the work ran.
func saveResult[T any](t *attempt, v T, timeout time.Duration) error {
	p := t.p
	b, err := encodeResult(v)
	if err != nil {
		t.r.Tries++
		saved, _ := p.saveAny(unsavedError{fmt.Errorf("the result: %w", err)}, "in the call's error")
		t.runLastAfters(saved, false)
		return p.failSaved(t.r, saved, false) // the work ran: no definite no
	}
	if err := p.sealOutput(&t.r, b, timeout); err != nil {
		return t.failed(unsealedError(err.Error()))
	}
	end, err := p.clock()
	if err != nil {
		t.runAftersFor(err)
		return err
	}
	t.r.Status = journal.StatusDone
	t.r.KeyUse = ""
	t.r.Definite = true
	t.r.Err = nil
	t.r.Ended = end
	t.r.Tries = t.r.Tries + 1
	t.r.Writer = writerOf[T](p.flow, p.version)
	t.runAftersFor(nil)
	return p.put(t.r)
}

// sealOutput seals a record's result under the host's codec, whatever codec
// wrote its input.
func (p *pass) sealOutput(r *journal.Record, plain []byte, timeout time.Duration) (err error) {
	if r.Output, err = p.seal(r.Key, journal.PayloadOutput, plain, timeout); err != nil {
		r.Output = nil
		return err
	}
	r.OutCodec = p.codec.Name()
	return nil
}

// mayHaveActed reports whether the last try of a call, which now runs again, may
// have had its effect with no key a later answer can be matched by: it was
// running when its worker died or stopped, it snoozed, or it failed with no
// definite no.
func mayHaveActed(r journal.Record) bool {
	if r.Keyed || r.ReadOnly || r.NoEffect {
		return false
	}
	switch r.Status {
	case journal.StatusRunning, journal.StatusSnooze:
		return true
	}
	return r.Status == journal.StatusRetry && !r.Definite
}

// keyUseAfter is a Keyed call's KeyUse once a try of it ended with no answer under
// the key. acted says that the try may have done its work: every one that ran and did
// not end on a definite no, also when it never read the key. An action may be safe to
// repeat without it, and it did the work all the same.
func keyUseAfter(r journal.Record, acted bool) journal.KeyUse {
	switch {
	case !r.Keyed || r.ReadOnly || r.NoEffect:
		return ""
	case acted || r.KeyUse == journal.KeyOpen:
		return journal.KeyOpen
	}
	return journal.KeyUnread
}

// runTry runs a call's function once, with its deadline. A try that ran out of its
// time counts as one that used its key: the action may still be running and read it.
func runTry[T any](c context.Context, sc *scope, w work[T]) (T, error) {
	p := sc.p
	sc.busy.Add(1)
	defer sc.busy.Add(-1)
	p.crew.inflight.Add(1)
	defer p.crew.endCall()
	exec := func(ctx context.Context) (v T, err error) {
		err = guarded(ctx, func(ctx context.Context) (err error) {
			v, err = w.run(ctx)
			return err
		})
		return v, err
	}
	if w.timeout == 0 {
		return exec(c)
	}
	ctx, cancel := context.WithTimeout(c, w.timeout)
	defer cancel()
	type outcome struct {
		v   T
		err error
	}
	ch := make(chan outcome, 1) // buffered: a late action never blocks on it
	go func() {
		o := outcome{err: errOwnGoroutine}
		defer func() { ch <- o }()
		o.v, o.err = exec(ctx)
	}()
	late := fmt.Errorf("%w: no answer within %v (an action that ignores its context may still be running)", ErrTimeout, w.timeout)
	select {
	case o := <-ch:
		if o.err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			markUsed(c)
			return o.v, late // whatever the action called it
		}
		return o.v, o.err
	case <-ctx.Done():
		if c.Err() != nil { // the pass was stopped, not this try: its calls in flight are waited for
			o := <-ch
			return o.v, o.err
		}
		markUsed(c)
		var zero T
		return zero, late
	}
}

// markUsed notes that the call running on ctx may have used its key.
func markUsed(ctx context.Context) {
	if cs, ok := ctx.Value(callStateKey{}).(*callState); ok {
		cs.used.Store(true)
	}
}

// errOwnGoroutine is a try whose action ended its goroutine (runtime.Goexit).
var errOwnGoroutine = errors.New("workflow: the action ended its own goroutine")

// guarded turns a panic into the try's error, so one bad reply fails one try
// and never the worker. What the error's own methods do is read later, in
// judge.
func guarded(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = panicError("in the call", v)
		}
	}()
	return fn(ctx)
}

// savedResult decodes a call's result from its saved bytes, on the pass that
// ran it too, so the first pass and every later one see the same value.
func savedResult[T any](p *pass, r journal.Record) (T, error) {
	var v T
	if err := p.open(r.OutputCodec(), r.Key, journal.PayloadOutput, r.Output, &v); err != nil {
		var zero T
		return zero, p.halt(p.unreadable(err, decodeError("the result of "+r.Key, r.Writer, writerOf[T](p.flow, p.version), err)))
	}
	return v, nil
}

// tooLate reports whether r's next try would start past its policy's Until,
// and the failure the call then ends with. It is no answer of the provider, so it is a
// definite no only for a call that was never sent.
func (p *pass) tooLate(r *journal.Record, policy RetryPolicy, now time.Time) (saved *journal.SavedError, no, over bool) {
	if !policy.untilPassed(r.Started, now) {
		return nil, false, false
	}
	no = isUnsentSoFar(*r)
	cut, last := r.Status == journal.StatusRunning, r.Err
	switch {
	case cut:
		r.Tries++ // it ran
	case r.Status == journal.StatusSnooze:
		last = p.save(Snooze(0)) // a snooze is not kept in r.Err, which is an earlier try's
	}
	if saved = p.codes.tooLateError("call", cut, last); no {
		r.KeyUse = keyUseAfter(*r, false) // the code may have made it Keyed since the last try
		saved = p.besideOlderWork(*r, saved)
	}
	return saved, no, true
}

// snoozeEnd is the call's final failure when a snooze does not fit (it
// snoozed the most a call may, or would wake past its policy's Until), nil
// when it does. try decides it before the After runs.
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

// judge reads a failed try's error under readSafely. r has the request and the KeyUse
// the call has when the error is a definite no.
func (p *pass) judge(r journal.Record, policy RetryPolicy, now time.Time, terr error) verdict {
	v, _ := readSafely(terr, "in the call's error", func(err error, plain bool) verdict {
		if plain {
			policy.DelayFor = nil // it may be what panicked
		}
		return p.verdictOf(r, policy, now, err)
	})
	if v.final && v.definite { // while a try follows, its end says it
		v.saved = p.besideOlderWork(r, v.saved)
	}
	return v
}

func (p *pass) verdictOf(r journal.Record, policy RetryPolicy, now time.Time, err error) verdict {
	v := verdict{err: err}
	if d, ok := snoozeDelay(err); ok { // decided before the After, so it sees what the core saves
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
// definite no. Only the action's own answer decides: a try that was
// never sent is definite, and a call that failed for good is definite when the
// action marked its answer Permanent. Host code never decides it: hooks are
// watch-only.
func isDefiniteNo(terr error, final bool) bool {
	if final {
		return isDefinite(terr)
	}
	return isUnsent(terr)
}

// fail saves a call's final failure and returns it as every later pass will.
func (p *pass) fail(r journal.Record, cause error) error {
	saved, no := p.finalError(r, cause)
	return p.failSaved(r, saved, no)
}

// finalError is a call's final failure as it is saved, and whether it is a definite no.
func (p *pass) finalError(r journal.Record, cause error) (saved *journal.SavedError, no bool) {
	saved, _ = readSafely(cause, "in the call's error", func(err error, _ bool) *journal.SavedError {
		no = isDefiniteNo(err, true)
		return p.save(err)
	})
	if no {
		saved = p.besideOlderWork(r, saved)
	}
	return saved, no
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
