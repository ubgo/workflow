package workflow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// Action is what Do runs: a reusable job with a permanent name. Any type with
// these two methods is one, so an action package never imports this one. Run
// gets a plain context, so an action cannot make saved calls.
type Action[In, Out any] interface {
	Name() string
	Run(ctx context.Context, in In) (Out, error)
}

// DryRunner is an optional interface of an Action that can rehearse itself.
type DryRunner[In, Out any] interface {
	CanDryRun() bool
	DryRun(ctx context.Context, in In) (Out, error)
}

// Keyed is an optional interface of an Action that sends CallKey to its
// provider as an idempotency key. It is the author's promise: a reset warns
// about every finished effect whose action does not make it. An action that
// only reads says so with a method ReadOnly() bool.
type Keyed interface{ Keyed() bool }

func isKeyed(a any) bool {
	k, ok := a.(Keyed)
	return ok && k.Keyed()
}

// An action that changes nothing outside the run, yet must not run in a
// rehearsal, says so with a method NoEffect() bool (design 4.2): undo and the
// reset preview count no effect for it.
func isNoEffect(a any) bool {
	n, ok := a.(interface{ NoEffect() bool })
	return ok && n.NoEffect()
}

func isReadOnly(a any) bool {
	r, ok := a.(interface{ ReadOnly() bool })
	return ok && r.ReadOnly()
}

// CallOption is an option of Do and Run.
type CallOption interface{ callOpt(*callSettings) }

type callSettings struct {
	retry    *RetryPolicy
	timeout  time.Duration
	readOnly bool
}

// RetryOption is what Retry returns.
type RetryOption struct{ p RetryPolicy }

// Retry says how a call tries again; on Define it is the default for the
// flow's calls. A failed try is retried inside the call, under the same
// CallKey, and the body sees only the last outcome. Without a policy a call
// fails at its first failed try.
func Retry(p RetryPolicy) RetryOption { return RetryOption{p} }

func (o RetryOption) defineOpt(s *flowSettings) { s.retry = o.p }
func (o RetryOption) callOpt(s *callSettings)   { s.retry = &o.p }

// TimeoutOption is what Timeout returns.
type TimeoutOption struct{ d time.Duration }

// Timeout gives up after d; 0 means never. On Do and Run it bounds each try:
// at d the try fails with ErrTimeout even when the action ignores its context,
// and then a retry may run beside it. That bound is real time, also in a test
// with a clock of its own: a fake clock cannot stop an outside call. On Call it ends the call and cancels the
// child. On Wait it ends the wait. On Define it bounds the whole run, every
// generation of it, and ends it cancelled.
func Timeout(d time.Duration) TimeoutOption { return TimeoutOption{max(d, 0)} }

func (o TimeoutOption) defineOpt(s *flowSettings) { s.timeout = o.d }
func (o TimeoutOption) callOpt(s *callSettings)   { s.timeout = o.d }
func (o TimeoutOption) childOpt(s *childSettings) { s.timeout = o.d }
func (o TimeoutOption) waitOpt(s *waitSettings)   { s.timeout = o.d }

type readOnlyOption struct{}

func (readOnlyOption) callOpt(s *callSettings) { s.readOnly = true }

// ReadOnly marks a Run that only reads (the time, a setting, a row): it runs
// for real in a dry run, and a reset does not warn about it.
func ReadOnly() CallOption { return readOnlyOption{} }

// work is one Do or Run on its way through a pass.
type work[T any] struct {
	call
	input    []byte // for the run page and undo
	keyed    bool
	readOnly bool
	noEffect bool
	run      func(context.Context) (T, error)
	bind     func(probe *seal.Probe) (func(context.Context) (T, error), error) // a Do's run for one try, with an input of its own
	retry    RetryPolicy
	timeout  time.Duration
}

func (w *work[T]) settings(ctx Ctx, opts []CallOption) {
	var s callSettings
	for _, o := range opts {
		o.callOpt(&s)
	}
	w.timeout, w.readOnly = s.timeout, w.readOnly || s.readOnly
	if s.retry != nil {
		w.retry = *s.retry
	} else if sc, ok := scopeIn(ctx); ok {
		w.retry = sc.p.retry
	}
}

// Do runs an action once per run. The id names the call site and may repeat in
// a loop; the item goes in the input, which is saved and compared on every
// pass. A failed try is retried inside the call under its RetryPolicy with the
// same CallKey, and the body sees the result or the final failure, a
// *CallError. The action gets a copy of the input, decoded from its JSON on
// every try: what it changes stays in it. A worker that dies in the middle leaves the call to run again,
// so an action whose effect must not repeat sends CallKey to its provider.
func Do[In, Out any](ctx Ctx, id string, a Action[In, Out], in In, opts ...CallOption) (Out, error) {
	var zero Out
	if err := callTypes(id, reflect.TypeFor[In](), reflect.TypeFor[Out]()); err != nil {
		return zero, misuse(ctx, err)
	}
	canon, err := canonical(in)
	if err != nil {
		return zero, misuse(ctx, err)
	}
	w := work[Out]{call: call{id: id, kind: journal.KindDo, what: a.Name(), canon: canon, in: reflect.TypeFor[In]()}, input: canon, keyed: isKeyed(a), readOnly: isReadOnly(a), noEffect: isNoEffect(a)}
	w.settings(ctx, opts)
	fn := a.Run
	if inDryRun(ctx) {
		if d, ok := a.(DryRunner[In, Out]); ok && d.CanDryRun() {
			fn = d.DryRun
		} else if !w.readOnly {
			fn = func(context.Context, In) (Out, error) { return zero, noDryRun("action " + a.Name()) }
		}
	}
	w.bind = func(probe *seal.Probe) (func(context.Context) (Out, error), error) {
		own, err := copyInput(id, canon, in, probe)
		return func(c context.Context) (Out, error) { return fn(c, own) }, err
	}
	return execute(ctx, w)
}

// copyInput decodes a call's input for one try, so what the action changes in it
// reaches neither the body nor the next try.
func copyInput[In any](id string, canon []byte, live In, probe *seal.Probe) (In, error) {
	var own In
	if err := unmarshal(canon, &own); err != nil {
		return own, fmt.Errorf("%w: the input of %s encodes, but its %T cannot be decoded again for the action: %w", ErrMisuse, id, live, undecoded{err})
	}
	if probe != nil {
		if field, lost := seal.Lost(live, own); lost {
			probe.LossyInput(id, field, live, own)
		}
	}
	return own, nil
}

// Run runs fn once per run: a small piece of work with no action of its own,
// and the place for the time, a random number or a database read. It has no
// input to compare, so its id is unique in a generation. An effect that must
// be deduped across resets belongs in a Do.
func Run[T any](ctx Ctx, id string, fn func(ctx context.Context) (T, error), opts ...CallOption) (T, error) {
	if err := callTypes(id, reflect.TypeFor[T]()); err != nil {
		var zero T
		return zero, misuse(ctx, err)
	}
	w := work[T]{call: call{id: id, kind: journal.KindRun}, run: fn}
	w.settings(ctx, opts)
	if inDryRun(ctx) && !w.readOnly {
		w.run = func(context.Context) (T, error) { var zero T; return zero, noDryRun("run " + id) }
	}
	return execute(ctx, w)
}

// callTypes refuses a call one of whose types cannot be checked for its
// required fields (plainTags), before a record is written.
func callTypes(id string, types ...reflect.Type) error {
	for _, t := range types {
		if err := plainTags(t); err != nil {
			return fmt.Errorf("call %s: %w", id, err)
		}
	}
	return nil
}

func inDryRun(ctx Ctx) bool {
	sc, ok := scopeIn(ctx)
	return ok && sc.p.req.DryRun
}

func noDryRun(what string) error {
	return Permanent(fmt.Errorf("%w: %s has no dry run and does not say it only reads", ErrNoDryRun, what))
}

// misuse fails the run, whatever the body does with the returned error.
func misuse(ctx Ctx, err error) error {
	sc, serr := scopeOf(ctx)
	if serr != nil {
		return serr
	}
	return sc.p.halt(err)
}

// execute returns a call's saved outcome, or runs its next try.
func execute[T any](ctx Ctx, w work[T]) (T, error) {
	var zero T
	m, err := resolveCall(ctx, w.call)
	if err != nil {
		return zero, err
	}
	p, r := m.sc.p, m.rec
	switch {
	case !m.found:
		r = journal.Record{Key: m.key, ID: w.id, Kind: w.kind, Action: w.what, Attempt: p.run.Attempt, Keyed: w.keyed, ReadOnly: w.readOnly, NoEffect: w.noEffect}
		r.Compensates = compensates(ctx)
	case r.Status == journal.StatusDone:
		return savedResult[T](p, r)
	case r.Status == journal.StatusFailed: // for good: only a reset runs it again
		return zero, p.callError(r)
	case p.req.Replay:
		return zero, p.park(m.sc)
	case r.Status == journal.StatusRetry || r.Status == journal.StatusSnooze:
		now, err := p.clock()
		if err != nil {
			return zero, err
		}
		if now.Before(r.WakeAt) {
			return zero, p.park(m.sc, backoff(r, w.retry))
		}
	case r.Reclaims >= p.req.MaxReclaims:
		r.Tries++
		return zero, p.fail(r, fmt.Errorf("%w: %d workers that held the run died or lost it while the call ran", errAbandoned, r.Reclaims))
	}
	if m.found && w.retry.Until > 0 {
		now, err := p.clock()
		if err != nil {
			return zero, err
		}
		if saved, over := p.tooLate(&r, w.retry, now); over {
			return zero, p.failSaved(r, saved, false)
		}
	}
	if w.bind != nil {
		if w.run, err = w.bind(seal.ProbeOf(p.base)); err != nil {
			return zero, p.halt(err)
		}
	}
	if w.canon != nil && r.Canon == nil { // new, or failed before anything was sent
		err := m.bad
		if err == nil {
			r.InputFP, r.Request = m.fp, requestKey(p.run.Instance, w.id, m.hash[:hashDigits], m.n)
			r.Codec = p.codec.Name() // of this host, whichever made the record
			r.Canon, err = p.seal(m.key, journal.PayloadInput, w.canon, w.timeout)
		}
		if err != nil {
			if err = p.interruptedOr(err); isGiveBack(err) || p.interrupted() != nil {
				return zero, p.halt(err)
			}
			r.InputFP, r.Request = "", ""
			now, cerr := p.clock()
			if cerr != nil {
				return zero, cerr
			}
			return zero, p.failedTry(m.sc, r, w.retry, p.judge(r, w.retry, now, unsentError{err}), now)
		}
		r.Input = r.Canon
	}
	return try(ctx, m.sc, r, w)
}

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
	was, made := t.p.recs[t.r.Key]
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
	t.r.Status, t.r.Definite, t.r.Err, t.r.Ended, t.r.Tries, t.r.Writer = journal.StatusDone, true, nil, end, t.r.Tries+1, writerOf[T](p.flow, p.version)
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

// snoozeLimit is a call's failure for a snooze that does not fit.
type snoozeLimit string

func (e snoozeLimit) Error() string { return "workflow: " + string(e) }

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

// readSafely is the one place the core reads an error app code made, and
// runs app code on it: the error's own methods (Error, Unwrap, Is, As,
// Permanent), the codes table's matches and a policy's DelayFor run only
// inside read. When one panics, read runs again with plain set, on a plain
// error that carries the panic, and that error stands in for err: the try or
// the body fails once with it under its policy, the After runs once with it,
// and no record is left running (design 4.6). With plain set, read calls no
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
	_ = faultEnd(err)
	_, _ = snoozeDelay(err)
	_, _ = isUnsent(err), isDefinite(err)
	_ = wrapsCall(err, "")
	_, _ = callAndCode(nil, err)
}

// saveAny is p.save for an error app code may have made.
func (p *pass) saveAny(err error, where string) (*journal.SavedError, error) {
	return readSafely(err, where, func(err error, _ bool) *journal.SavedError { return p.save(err) })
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
		r.Status, r.WakeAt, r.Err, r.Definite = journal.StatusRetry, v.wakeAt, v.saved, v.definite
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

// Sleep parks the run until d after the moment the call is first reached, by
// the host's clock. No worker is held meanwhile.
func Sleep(ctx Ctx, id string, d time.Duration) error {
	m, err := resolveCall(ctx, call{id: id, kind: journal.KindSleep})
	if err != nil {
		return err
	}
	p, r := m.sc.p, m.rec
	if m.found && r.Status == journal.StatusDone {
		return nil
	}
	if m.found && p.req.Replay {
		return p.park(m.sc)
	}
	now, err := p.clock()
	if err != nil {
		return err
	}
	if !m.found {
		r = journal.Record{Key: m.key, ID: id, Kind: journal.KindSleep, Status: journal.StatusWaiting, Attempt: p.run.Attempt, Started: now, WakeAt: now.Add(max(d, 0))}
	}
	over := p.req.DryRun || !now.Before(r.WakeAt) // a rehearsal does not wait
	if over {
		r.Status, r.Definite, r.Ended = journal.StatusDone, true, now
	}
	if over || !m.found {
		if err := p.put(r); err != nil {
			return err
		}
	}
	if over {
		return nil
	}
	return p.park(m.sc, journal.Waiting{Kind: journal.KindSleep, Key: m.key, Until: r.WakeAt})
}

// EventOption is an option of Event.
type EventOption interface{ eventOpt(*eventSettings) }

type eventSettings struct{ attrs []slog.Attr }

type eventFunc func(*eventSettings)

func (f eventFunc) eventOpt(s *eventSettings) { f(s) }

// Attrs adds attributes to an Event.
func Attrs(attrs ...slog.Attr) EventOption {
	return eventFunc(func(s *eventSettings) { s.attrs = append(s.attrs, attrs...) })
}

// Event saves a line in the run's history once: "spend refused: budget used
// up". Before a Wait it says what a person is asked.
func Event(ctx Ctx, id, msg string, opts ...EventOption) error {
	var s eventSettings
	for _, o := range opts {
		o.eventOpt(&s)
	}
	line := journal.EventLine{Msg: msg, Attrs: attrMap(s.attrs)}
	b, err := encodeResult(line)
	if err != nil {
		if !errors.Is(err, ErrSecret) {
			err = fmt.Errorf("%w: event %s: %w", ErrMisuse, id, err)
		}
		return misuse(ctx, err)
	}
	m, err := resolveCall(ctx, call{id: id, kind: journal.KindEvent})
	if err != nil {
		return err
	}
	p := m.sc.p
	if m.found {
		return nil
	}
	now, err := p.clock()
	if err != nil {
		return err
	}
	if b, err = p.seal(m.key, journal.PayloadOutput, b, 0); err != nil {
		return p.halt(p.interruptedOr(err))
	}
	return p.put(journal.Record{Key: m.key, ID: id, Kind: journal.KindEvent, Status: journal.StatusDone, Definite: true, Attempt: p.run.Attempt, Output: b, Started: now, Ended: now})
}

func attrMap(attrs []slog.Attr) map[string]any {
	if len(attrs) == 0 {
		return nil
	}
	m := make(map[string]any, len(attrs))
	for _, a := range attrs {
		if v := a.Value.Resolve(); v.Kind() == slog.KindGroup {
			m[a.Key] = attrMap(v.Group())
		} else {
			m[a.Key] = v.Any()
		}
	}
	return m
}
