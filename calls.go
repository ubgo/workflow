package workflow

import (
	"context"
	"encoding/json"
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
// and then a retry may run beside it. On Call it ends the call and cancels the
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
		own, err := ownInput(id, canon, in, probe)
		return func(c context.Context) (Out, error) { return fn(c, own) }, err
	}
	return execute(ctx, w)
}

// ownInput decodes a call's input for one try, so what the action changes in it
// reaches neither the body nor the next try.
func ownInput[In any](id string, canon []byte, live In, probe *seal.Probe) (In, error) {
	var own In
	if err := json.Unmarshal(canon, &own); err != nil {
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
	w := work[T]{call: call{id: id, kind: journal.KindRun}, run: fn}
	w.settings(ctx, opts)
	if inDryRun(ctx) && !w.readOnly {
		w.run = func(context.Context) (T, error) { var zero T; return zero, noDryRun("run " + id) }
	}
	return execute(ctx, w)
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
	m, err := begin(ctx, w.call)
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
		return zero, p.fail(r, fmt.Errorf("%w: the call was running at %d crashes of its worker", errAbandoned, r.Reclaims))
	}
	if w.bind != nil {
		if w.run, err = w.bind(seal.ProbeOf(p.base)); err != nil {
			return zero, p.halt(err)
		}
	}
	if w.canon != nil && r.Canon == nil { // new, or failed before anything was sent
		err := m.bad
		if err == nil {
			r.InputFP, r.Request = m.fp, request(p.run.Instance, w.id, m.hash[:hashDigits], m.n)
			r.Codec = p.codec.Name() // of this host, whichever made the record
			r.Canon, err = p.seal(m.key, journal.PayloadInput, w.canon, w.timeout)
		}
		if err != nil {
			if err = p.stopOr(err); isGiveBack(err) || p.interrupted() != nil {
				return zero, p.halt(err)
			}
			r.InputFP, r.Request = "", ""
			return zero, p.failedTry(m.sc, r, w.retry, unsentError{err})
		}
		r.Input = r.Canon
	}
	return try(ctx, m.sc, r, w)
}

// try runs one try of a call and saves how it went. The call is in flight until
// that is saved: a pass that is being stopped waits for it, so what ran is not
// made again.
func try[T any](ctx Ctx, sc *scope, r journal.Record, w work[T]) (T, error) {
	var zero T
	p := sc.p
	release, err := p.begin()
	if err != nil {
		return zero, err
	}
	defer release()
	key := runCallKey(p.run.Instance, r.ID, r.Attempt)
	if r.Kind == journal.KindDo {
		key = journal.WithDecline(r.Request, p.run.Declines[r.Request])
	}
	// The Befores run before the try is marked running, and the Afters exactly
	// once when it ends, before its end is saved or the run parks (4.2): hooks
	// are watch-only, so neither changes what the try does or how it is saved.
	info := CallInfo{Run: p.req.Run, Key: r.Key, Kind: r.Kind, Action: r.Action, Try: r.Tries}
	hctx := p.before(callCtx{Context: ctx, cs: p.callState(key)}, info)
	watched := false
	ended := func(err error) {
		if !watched {
			watched = true
			p.after(hctx, info, err)
		}
	}
	running := false // the action is running: if the try unwinds now, the action ended its goroutine
	defer func() {   // the try unwound past every end below (a store error halted it): its After still runs, once
		if !watched {
			if running {
				ended(errOwnGoroutine)
				return
			}
			ended(p.stopCause(nil))
		}
	}()
	if hp := p.hooked.Load(); hp != nil {
		ended(*hp)
		return zero, p.halt(*hp)
	}
	if ie := p.interrupted(); ie != nil || p.fault.Load() != nil { // the pass was stopped, or lost its run, while the Befores ran: nothing runs
		ended(p.stopCause(ie))
		return zero, p.halt(ie)
	}
	// The call's clocks start once the Befores returned: a Before may block
	// (a person asked at a prompt, design 4.2), and that time counts against
	// neither the call's Timeout (runTry starts it) nor its retry window.
	start, err := p.clock()
	if err != nil {
		ended(err)
		return zero, err
	}
	if r.Started.IsZero() {
		r.Started = start
	}
	r.Status, r.WakeAt, r.Definite = journal.StatusRunning, time.Time{}, false
	if err := p.put(r); err != nil {
		ended(err)
		return zero, err
	}
	running = true
	v, terr := runTry(hctx, sc, w)
	running = false
	if terr != nil {
		if d, ok := snoozed(terr); ok { // decided before the After, so it sees what the core saves (4.6)
			now, err := p.clock()
			if err != nil {
				ended(err)
				return zero, err
			}
			if end := snoozeEnd(r, w.retry, now, d); end != nil {
				terr = end
			}
		}
		ended(terr)
		if ie := p.interrupted(); ie != nil { // it failed because the pass is stopping: the record stays running
			return zero, p.halt(ie)
		}
		return zero, p.failedTry(sc, r, w.retry, terr)
	}
	b, err := encodeResult(v)
	if err != nil {
		r.Tries++
		cause := unsavedError{fmt.Errorf("the result: %w", err)}
		ended(cause)
		return zero, p.fail(r, cause)
	}
	if err := p.sealOutput(&r, b, w.timeout); err != nil {
		cause := unsealedError(err)
		ended(cause)
		if ie := p.interrupted(); ie != nil { // it says nothing: the call runs again under its key
			return zero, p.halt(ie)
		}
		return zero, p.failedTry(sc, r, w.retry, cause)
	}
	end, err := p.clock()
	if err != nil {
		ended(err)
		return zero, err
	}
	r.Status, r.Definite, r.Err, r.Ended, r.Tries, r.Writer = journal.StatusDone, true, nil, end, r.Tries+1, writerOf[T](p.flow, p.version)
	ended(nil)
	if err := p.put(r); err != nil {
		return zero, err
	}
	kept, err := savedResult[T](p, r)
	if probe := seal.ProbeOf(p.base); probe != nil && err == nil {
		if field, lost := seal.Lost(v, kept); lost {
			probe.Lossy(r.Key, field, v, kept)
		}
	}
	return kept, err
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
// and never the worker.
func guarded(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = panicError("in the call", v)
		}
	}()
	if err = fn(ctx); err != nil {
		_ = err.Error() // an Error method that panics (a typed nil) is a panic in the action: every later step reads the text (M1 blind review 10, I1)
	}
	return err
}

// failedTry saves a failed try: due again under the policy, or failed.
func (p *pass) failedTry(sc *scope, r journal.Record, policy RetryPolicy, terr error) error {
	now, err := p.clock()
	if err != nil {
		return err
	}
	if errors.As(terr, new(snoozeLimit)) { // try decided it: the call fails for good
		r.Tries++
		return p.fail(r, terr)
	}
	if d, ok := snoozed(terr); ok { // try decided it fits
		r.Snoozes++
		r.Status, r.WakeAt = journal.StatusSnooze, now.Add(d)
		if err := p.put(r); err != nil {
			return err
		}
		return p.park(sc, backoff(r, policy))
	}
	r.Tries++
	if r.Started.IsZero() {
		r.Started = now
	}
	r.Definite = declined(terr, false)
	e := p.save(terr)
	e.Try, e.At = r.Tries, now
	r.TryErrs = append(append([]journal.SavedError{}, r.TryErrs...), *e)
	if n := len(r.TryErrs); n > journal.MaxTryErrs {
		r.TryErrs = r.TryErrs[n-journal.MaxTryErrs:]
	}
	if at, ok := policy.next(r.Tries, r.Started, now, terr); ok {
		r.Status, r.WakeAt, r.Err = journal.StatusRetry, at, e
		if err := p.put(r); err != nil {
			return err
		}
		return p.park(sc, backoff(r, policy))
	}
	return p.fail(r, terr)
}

// declined is the one place that decides whether a failed try leaves its call a
// definite no (4.8, "Only the action's own answer decides"): a try that was
// never sent is definite, and a call that failed for good is definite when the
// action marked its answer Permanent. Host code never decides it: hooks are
// watch-only (4.2).
func declined(terr error, final bool) bool {
	if final {
		return definite(terr)
	}
	return unsent(terr)
}

// fail saves a call's final failure and returns it as every later pass will.
func (p *pass) fail(r journal.Record, cause error) error {
	now, err := p.clock()
	if err != nil {
		return err
	}
	r.Status, r.WakeAt, r.Ended = journal.StatusFailed, time.Time{}, now
	r.Definite, r.Err = declined(cause, true), p.save(cause)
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

// SleepOption is an option of Sleep. It has no member yet.
type SleepOption interface{ sleepOpt() }

// Sleep parks the run until d after the moment the call is first reached, by
// the host's clock. No worker is held meanwhile.
func Sleep(ctx Ctx, id string, d time.Duration, opts ...SleepOption) error {
	m, err := begin(ctx, call{id: id, kind: journal.KindSleep})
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
	m, err := begin(ctx, call{id: id, kind: journal.KindEvent})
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
		return p.halt(p.stopOr(err))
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
