package workflow

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"strings"
	"time"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// Action is what Do runs: a reusable job with a permanent name. Any type with
// these two methods is one, so an action package never imports this one. Run
// gets a plain context, so an action cannot make saved calls.
type Action[In, Out any] interface {
	// Name is what the history and the logs call the action: UTF-8, not empty and with no
	// zero byte, or Do stops the run with ErrMisuse before it acts. It never changes: a
	// saved call whose action has another name now stops its run as changed.
	Name() string
	// Run does the work once. An error is a failed try, and the call's
	// RetryPolicy decides whether there is another; Permanent ends it at once.
	Run(ctx context.Context, in In) (Out, error)
}

// DryRunner is an optional interface of an Action that can rehearse itself.
type DryRunner[In, Out any] interface {
	// CanDryRun reports whether DryRun may be used. Without it a rehearsal that
	// reaches the action fails with ErrNoDryRun.
	CanDryRun() bool
	// DryRun is called in place of Run in a rehearsal: it changes nothing outside
	// and returns what Run would, as far as it can tell.
	DryRun(ctx context.Context, in In) (Out, error)
}

// Keyed is an optional interface of an Action that sends CallKey to its
// provider as an idempotency key. It is the author's promise: a reset warns
// about every finished effect whose action does not make it. An action that has
// no effect to repeat is a ReadOnlyAction or a NoEffectAction.
//
// An action that is safe to repeat for another reason may make the promise too,
// such as one that writes a row under an id from its input: made twice, it leaves
// the same one row. When it does not read CallKey, a [Permanent] of a later try does
// not answer for an earlier one that got no answer: the row may be there, so the call
// may have happened, and IsPermanent is false. Do not name its call in [NextKey]: with the
// same id from the input it leaves the same one row, and undo would then give that back once
// for each attempt.
//
// A key counts at one provider only. When the app can change its provider, choose it in a
// Run with ReadOnly before the Do, and put its name in the input. Then a retry goes where
// the first try went. An action that reads the setting itself may charge at one provider,
// lose the answer, and charge again at the other.
//
// A new release may take the promise back. A call that waits for its next try then counts
// as one that sends no key, and each of its tries that got no answer as one that may have
// acted. A promise that is new counts from the next call on.
type Keyed interface {
	// Keyed reports whether Run sends CallKey to the provider, or is as safe to
	// repeat without it.
	Keyed() bool
}

func isKeyed(a any) bool {
	k, ok := a.(Keyed)
	return ok && k.Keyed()
}

// ReadOnlyAction is an optional interface of an Action that only reads: a dry run
// calls it for real, and a reset does not warn about it. For a Run it is the
// option ReadOnly.
//
// A new release may take it back. A call that waits for its next try then counts as one
// with an effect, and its tries so far as ones that may have acted. A call that has ended
// keeps what was said of it: look by hand at what those did.
type ReadOnlyAction interface {
	// ReadOnly reports whether Run only reads.
	ReadOnly() bool
}

// NoEffectAction is an optional interface of an Action that changes nothing
// outside the run and yet must not run in a rehearsal, such as one that draws a
// number. A reset does not warn about it, and there is nothing to give back.
// Say it too of an action that only fills a cache or a work file, which a second try
// writes over and nobody has to take back: package undo passes over such a call, also
// when nobody knows how it ended. What a new release changes in it holds as for
// [ReadOnlyAction].
type NoEffectAction interface {
	// NoEffect reports whether Run leaves nothing behind outside the run that
	// somebody would have to take back.
	NoEffect() bool
}

func isNoEffect(a any) bool {
	n, ok := a.(NoEffectAction)
	return ok && n.NoEffect()
}

func isReadOnly(a any) bool {
	r, ok := a.(ReadOnlyAction)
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

// Retry says how a call tries again; on Define it is the default for the flow's calls. A
// failed try is retried inside the call, under the same CallKey, and the body sees only the
// last outcome. A loop around the call does not do that: each round is a new request with a
// new key. Without a policy a call fails at its first failed try. What the body does after
// the call waits until its last try is over, which a long Until puts off for days: give work
// that need not wait a branch of [Go].
//
// A try that failed may have done its work: the reply was lost, or the codec could not
// take the result. So give a policy to an action that sends its key, or whose work may
// be done twice.
func Retry(p RetryPolicy) RetryOption { return RetryOption{p} }

func (o RetryOption) defineOpt(s *flowSettings) { s.retry = o.p }
func (o RetryOption) callOpt(s *callSettings)   { s.retry = &o.p }

// TimeoutOption is what Timeout returns.
type TimeoutOption struct{ d time.Duration }

// Timeout gives up after d. 0 means never, so for a time you compute, as with
// time.Until, give -1 when it is exactly 0. Below 0 the time is already over, as
// for a deadline that passed before a late run reached the call: that fails at
// once with ErrTimeout, with no retry, and nothing is called or started. A Wait then
// takes a signal that is there already, and fails only without one; with SinceReached it
// passes over that one too, so a new wait always fails.
// ExampleTimeout_untilADate waits until a date.
//
// On Do and Run it bounds each try: at d the try fails with ErrTimeout even when the
// action ignores its context, and then a retry may run beside it. A result that
// comes at the same moment as d may be lost to it: the try then counts as timed out,
// though it was done. That bound is real time, also in a test with a clock of its
// own: a fake clock cannot stop an outside call. On Call it ends the call and
// cancels the child, unless the child is detached. On Wait it ends the wait; a
// signal kept before then still decides it.
//
// While a run stands changed, after a deploy that does not fit it, the time of a Call stands
// still, and so does that of a Wait or Select for the children of a Spawn (Done, Ended). That
// of a wait for signals from outside alone goes on, since it is often a date.
//
// On Define it bounds the whole run, every generation of it, and ends it cancelled: no line of it
// runs any more, so it gives nothing back, and it takes no reset. For a flow that moves money put a
// Timeout on each Wait and an Until into each Retry instead. On Define a time below 0 is refused
// with ErrMisuse. That time starts with the run, or at its At, so the wait in a queue counts, and a
// pause does too (Engine.Pause). It starts again at a resume, at a reset, and when a parent starts
// the child again.
func Timeout(d time.Duration) TimeoutOption { return TimeoutOption{d} }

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
	readOnly bool
	noEffect bool
	run      func(context.Context) (T, error)
	bind     func(probe *seal.Probe) (func(context.Context) (T, error), error) // a Do's run for one try, with an input of its own
	retry    RetryPolicy
	timeout  time.Duration
}

// settings puts the options on the call. An error is a policy that cannot be meant.
func (w *work[T]) settings(ctx Ctx, opts []CallOption) error {
	var s callSettings
	for o := range given(opts) {
		o.callOpt(&s)
	}
	w.timeout, w.readOnly = s.timeout, w.readOnly || s.readOnly
	w.looks = w.readOnly || w.noEffect
	if s.retry != nil {
		w.retry = *s.retry
	} else if sc, ok := scopeIn(ctx); ok {
		w.retry = sc.p.retry
	}
	if w.retry.Until < 0 { // the rest of a time that is over: the shortest there is, which allows no second try
		w.retry.Until = 1
	}
	if err := w.retry.check(); err != nil {
		return fmt.Errorf("call %s: %w", w.id, err)
	}
	return nil
}

// Do runs an action once per run. The id names the call site and may repeat in a
// loop; the item goes in the input, which is saved and compared on every pass. The id of
// this and of every other saved call has 1 to 128 bytes of letters, digits and "._-:@+=".
// It is tried once, unless Retry says otherwise, here or on Define: then a
// failed try is made again inside the call with the same CallKey, and the body
// sees the result or the final failure, a *CallError. The action gets a copy of
// the input, decoded from its JSON on every try: what it changes stays in it. A
// worker that dies in the middle leaves the call to run again, so an action
// whose effect must not repeat sends CallKey to its provider.
//
// The result is saved as JSON. One that JSON would lose, a value that does not encode
// or a string that is not valid UTF-8, fails the call with ErrUnsaved, though the work
// was done: put binary in a []byte.
//
// To try again, give it Retry. In a loop of your own each Do, also one with an equal
// input, is another request, with another key: after a lost reply it can charge a second
// time.
//
// When the pass ends during the call, since the worker stops, the run is cancelled or
// the next try comes later, Do does not return: the body ends there, its defers run,
// and a later pass, if one comes, calls Do again. So every error that the body gets is
// the outcome of the call. The other saved calls do the same.
func Do[In, Out any](ctx Ctx, id string, a Action[In, Out], in In, opts ...CallOption) (Out, error) {
	var zero Out
	if err := callTypes(id, reflect.TypeFor[In](), reflect.TypeFor[Out]()); err != nil {
		return zero, misuse(ctx, err)
	}
	name := a.Name()
	if err := hostkit.CheckName("the name of an action", name); err != nil {
		return zero, misuse(ctx, fmt.Errorf("call %s: %w", id, err))
	}
	canon, err := canonical(in)
	if err != nil {
		return zero, misuse(ctx, err)
	}
	w := work[Out]{
		call:     call{id: id, kind: journal.KindDo, what: name, canon: canon, in: reflect.TypeFor[In](), keyed: isKeyed(a)},
		input:    canon,
		readOnly: isReadOnly(a),
		noEffect: isNoEffect(a),
	}
	if err := w.settings(ctx, opts); err != nil {
		return zero, misuse(ctx, err)
	}
	fn := a.Run
	if inDryRun(ctx) {
		if d, ok := a.(DryRunner[In, Out]); ok && d.CanDryRun() {
			fn = d.DryRun
		} else if !w.readOnly {
			fn = func(context.Context, In) (Out, error) { return zero, noDryRun("action " + name) }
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

// Run runs fn and saves its result: a small piece of work with no action of its own, and
// the place for the time, a random number or a database read. Once the result is saved, a
// later pass gets it and does not run fn. A try that a crash cut off is made again, and so
// is a call that a reset goes back over, so fn may run more than once. It has no input to
// compare, so give each Run of a generation an id of its own, since a second one with the
// same id fails the run with ErrMisuse: in a loop over things the name of the thing, in
// one that only counts the number of the round. An effect that must not happen twice
// belongs in a Do. A result that cannot be saved is ErrUnsaved, as in a Do.
func Run[T any](ctx Ctx, id string, fn func(ctx context.Context) (T, error), opts ...CallOption) (T, error) {
	if err := callTypes(id, reflect.TypeFor[T]()); err != nil {
		var zero T
		return zero, misuse(ctx, err)
	}
	w := work[T]{call: call{id: id, kind: journal.KindRun}, run: fn}
	if err := w.settings(ctx, opts); err != nil {
		var zero T
		return zero, misuse(ctx, err)
	}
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
	if m.found && !r.Finished() && !p.req.Replay {
		r = w.promisedStill(r)
	}
	switch {
	case !m.found:
		r = journal.Record{
			Key:      m.key,
			ID:       w.id,
			Kind:     w.kind,
			Action:   w.what,
			Attempt:  p.run.Attempt,
			Keyed:    w.keyed,
			ReadOnly: w.readOnly,
			NoEffect: w.noEffect,
		}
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
		r.KeyUse = keyUseAfter(r, true)
		return zero, p.fail(r, fmt.Errorf("%w: %d workers that held the run died or lost it while the call ran", errAbandoned, r.Reclaims))
	}
	if m.found && w.retry.Until > 0 {
		now, err := p.clock()
		if err != nil {
			return zero, err
		}
		if saved, no, over := p.tooLate(&r, w.retry, now); over {
			return zero, p.failSaved(r, saved, no)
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
			r.InputFP, r.Request, r.Meant = m.fp, requestKey(p.run.Instance, w.id, m.hash[:hashDigits], m.n), ""
			r.Codec = p.codec.Name() // of this host, whichever made the record
			r.Canon, err = p.seal(m.key, journal.PayloadInput, w.canon, w.timeout)
		}
		if err != nil {
			if err = p.interruptedOr(err); isGiveBack(err) || p.interrupted() != nil {
				return zero, p.halt(err)
			}
			now, cerr := p.clock()
			if cerr != nil {
				return zero, cerr
			}
			r.KeyUse = keyUseAfter(r, false)
			v := p.judge(r, w.retry, now, unsentError{err})                    // while r still names its request
			r.InputFP, r.Request, r.Meant = "", "", cmp.Or(r.Request, r.Meant) // a try before this one may know it
			return zero, p.failedTry(m.sc, r, w.retry, v, now)
		}
		r.Input = r.Canon
	}
	if w.timeout < 0 {
		return zero, p.failUnsent(r, -w.timeout, !m.found || isUnsentSoFar(m.rec))
	}
	return try(ctx, m.sc, r, w)
}

// isUnsentSoFar reports whether no try of a call that waits for its next one has sent
// anything: only such a try leaves a definite answer and is tried again (isDefiniteNo).
func isUnsentSoFar(r journal.Record) bool {
	return r.Status == journal.StatusRetry && r.Definite && !r.Unsure && !r.IsKeyOpen()
}

// promisedStill is the record of a call that gets another try, with what its action
// promises of itself. The code may have changed since the try before, so a promise counts
// only when both make it: the record speaks for every try. One that is taken back was
// perhaps never true, so the tries before it may have acted. A try that only looks now is no
// answer to the key of one that acted, though it may send the same: what it hears says
// nothing of what that one did.
func (w work[T]) promisedStill(r journal.Record) journal.Record {
	if w.canon != nil && r.Canon == nil || isUnsentSoFar(r) { // no try got as far as the action, so none made a promise
		r.Keyed, r.ReadOnly, r.NoEffect = w.keyed, w.readOnly, w.noEffect
		return r
	}
	open := r.IsKeyOpen() // also of a try that was cut off
	if (r.ReadOnly || r.NoEffect) && !w.readOnly && !w.noEffect {
		r.ReadOnly, r.NoEffect = false, false
		open = open || r.Status == journal.StatusRunning || r.Tries+r.Snoozes > 0
	}
	onlyLooksNow := (w.readOnly || w.noEffect) && !r.OnlyLooks()
	if r.Keyed = r.Keyed && w.keyed && !onlyLooksNow; !r.Keyed {
		r.KeyUse = ""
		r.Unsure = r.Unsure || open // no answer to a later try settles it
	} else if open {
		r.KeyUse = journal.KeyOpen
	}
	return r
}

// failUnsent fails a call for good whose time was over before it was reached,
// late by that much. never says that no earlier try can have sent it. The record keeps its
// request, though this try sent nothing.
func (p *pass) failUnsent(r journal.Record, late time.Duration, never bool) error {
	now, err := p.clock()
	if err != nil {
		return err
	}
	if r.Tries++; r.Started.IsZero() {
		r.Started = now
	}
	r.KeyUse = keyUseAfter(r, false)
	saved := p.save(fmt.Errorf("%w: the time for it was over %v before it was reached", ErrTimeout, late))
	if never {
		saved = p.besideOlderWork(r, saved)
	}
	return p.failSaved(r, saved, never)
}

// EventOption is an option of Event.
type EventOption interface{ eventOpt(*eventSettings) }

type eventSettings struct{ attrs []slog.Attr }

type eventFunc func(*eventSettings)

func (f eventFunc) eventOpt(s *eventSettings) { f(s) }

// Attrs adds attributes to an Event. An error and a duration are saved as their
// text, and so is a float that is NaN or infinite; any other value is saved as JSON. In the
// text of an error, a byte that is not UTF-8 becomes U+FFFD. The attributes of a group
// without a key stand beside the others, as in log/slog. Of two with one key, also in two
// Attrs, the last counts.
func Attrs(attrs ...slog.Attr) EventOption {
	return eventFunc(func(s *eventSettings) { s.attrs = append(s.attrs, attrs...) })
}

// Event saves a line in the run's history once: "spend refused: budget used up". Before a
// Wait it says what a person is asked. The id may repeat in a loop, and each is a line of
// its own, but not in a Go branch. A message or an attribute that is not valid UTF-8 is
// ErrMisuse: give the error of a provider to Attrs, which takes any text.
func Event(ctx Ctx, id, msg string, opts ...EventOption) error {
	var s eventSettings
	for o := range given(opts) {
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
	return p.put(journal.Record{
		Key:      m.key,
		ID:       id,
		Kind:     journal.KindEvent,
		Status:   journal.StatusDone,
		Definite: true,
		Attempt:  p.run.Attempt,
		Output:   b,
		Started:  now,
		Ended:    now,
	})
}

// attrMap is a list of attributes by key; of two with one key the last counts.
func attrMap(attrs []slog.Attr) map[string]any {
	if len(attrs) == 0 {
		return nil
	}
	m := make(map[string]any, len(attrs))
	addAttrs(m, attrs)
	return m
}

// addAttrs puts attributes in m. As in log/slog, those of a group without a key stand
// beside the others.
func addAttrs(m map[string]any, attrs []slog.Attr) {
	for _, a := range attrs {
		switch v := a.Value.Resolve(); {
		case v.Kind() != slog.KindGroup:
			m[a.Key] = attrValue(v)
		case a.Key == "":
			addAttrs(m, v.Group())
		default:
			m[a.Key] = attrMap(v.Group())
		}
	}
}

// attrValue is an attribute as its event keeps it. JSON writes most errors as {}
// and a duration as a bare number, so these two are kept as their text, and so is a
// float that JSON cannot hold: a rate of 0/0 in a line must not stop a run. An error
// of a secret type stays as it is: encoding the event then refuses it.
func attrValue(v slog.Value) any {
	x := v.Any()
	switch t := x.(type) {
	case time.Duration:
		return t.String()
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			return fmt.Sprint(t)
		}
	case error:
		if refuseSecret(t) == nil {
			return strings.ToValidUTF8(fmt.Sprint(t), "\uFFFD") // Sprint survives an error whose own method panics
		}
	}
	return x
}
