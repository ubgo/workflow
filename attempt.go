package workflow

import (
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
	v, terr := runTry(t.ctx, sc, w)
	t.running = false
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
// Its Afters run exactly once whatever ends it, before its end is saved or the
// run parks (4.2).
type attempt struct {
	p       *pass
	sc      *scope
	r       journal.Record
	policy  RetryPolicy
	info    CallInfo
	ctx     context.Context // the action's, with the values of the Befores
	watched bool            // the Afters ran
	running bool            // the action is running: if the try unwinds now, the action ended its goroutine
	own     error           // what the try failed with
}

// newAttempt runs the Befores: before the try is marked running, and
// watch-only like the Afters, so neither changes what the try does or how it is
// saved (4.2).
func (p *pass) newAttempt(ctx Ctx, sc *scope, r journal.Record, policy RetryPolicy) *attempt {
	key := runCallKey(p.run.Instance, r.ID, r.Attempt)
	if r.Kind == journal.KindDo {
		key = journal.WithDecline(r.Request, p.run.Declines[r.Request])
	}
	t := &attempt{p: p, sc: sc, r: r, policy: policy,
		info: CallInfo{Run: p.req.Run, Pass: p.req.Pass, Key: r.Key, Kind: r.Kind, Action: r.Action, Try: r.Tries}}
	t.ctx = p.before(callCtx{Context: ctx, cs: p.callState(key)}, t.info)
	return t
}

// runAfters runs the Afters with the try's error as it is saved, unless they ran.
func (t *attempt) runAfters(saved *journal.SavedError) {
	if !t.watched {
		t.watched = true
		t.p.after(t.ctx, t.info, saved)
	}
}

// runAftersFor is runAfters for an error that is not saved with the call.
func (t *attempt) runAftersFor(err error) {
	if !t.watched {
		saved, _ := t.p.saveAny(err, "in the try's error")
		t.runAfters(saved)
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
	// (a person asked at a prompt, design 4.2), and that time counts against
	// neither the call's Timeout (runTry starts it) nor its retry window.
	start, err := p.clock()
	if err != nil {
		t.runAftersFor(err)
		return err
	}
	if saved, over := p.tooLate(&t.r, t.policy, start); over { // the Befores blocked past Until
		t.runAfters(saved)
		return p.failSaved(t.r, saved, false)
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
	v := p.judge(t.r, t.policy, now, terr)
	t.runAfters(v.saved)
	if ie := p.interrupted(); ie != nil { // stopped while the After ran: the record stays running, and the call runs again under its key
		return p.halt(ie)
	}
	return p.failedTry(t.sc, t.r, t.policy, v, now)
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
		t.runAfters(saved)
		return p.failSaved(t.r, saved, false) // the work ran: no definite no
	}
	if err := p.sealOutput(&t.r, b, timeout); err != nil {
		return t.failed(unsealedError(err))
	}
	end, err := p.clock()
	if err != nil {
		t.runAftersFor(err)
		return err
	}
	t.r.Status = journal.StatusDone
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
// have had its effect with no key a later answer can be matched by (design 4.7,
// "What may stand"): it was running when its worker died or stopped, it
// snoozed, or it failed with no definite no.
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

// runTry runs a call's function once, with its deadline.
func runTry[T any](c context.Context, sc *scope, w work[T]) (T, error) {
	p := sc.p
	sc.busy.Add(1)
	defer sc.busy.Add(-1)
	p.inflight.Add(1)
	defer func() {
		p.inflight.Add(-1)
		p.mu.Lock()
		p.moved = time.Now()
		p.mu.Unlock()
	}()
	exec := func(ctx context.Context) (v T, err error) {
		err = guarded(ctx, func(ctx context.Context) (err error) {
			v, err = w.run(ctx)
			return err
		})
		return v, err
	}
	if w.timeout <= 0 {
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
			return o.v, late // whatever the action called it
		}
		return o.v, o.err
	case <-ctx.Done():
		if c.Err() != nil { // the pass was stopped, not this try: its calls in flight are waited for
			o := <-ch
			return o.v, o.err
		}
		var zero T
		return zero, late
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
