package workflow

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/journal"
)

// InlineOption is an option of RunInline.
type InlineOption interface{ inlineOpt(*inlineRun) }

type inlineFunc func(*inlineRun)

func (f inlineFunc) inlineOpt(r *inlineRun) { f(r) }

// Store keeps the run's journal in s, a filestore for example, so a later
// RunInline with the same RunIDOf continues it. Without it the journal is in
// memory and gone when RunInline returns.
//
// Payloads go through the store's codec: JSON, or the one journal.WithCodec
// gave it.
func Store(s journal.InlineStore) InlineOption {
	return inlineFunc(func(r *inlineRun) { r.store, r.durable, r.codec = s, true, codecOr(journal.CodecOf(s)) })
}

// DryRun rehearses the flow: Do runs the action's own DryRun, or the action
// itself when it only reads, and anything else fails with ErrNoDryRun. A
// rehearsal is always a run of its own, never resumed and never found by a
// real run; with RunIDOf, the name is only its label.
func DryRun() InlineOption { return inlineFunc(func(r *inlineRun) { r.dry = true }) }

// Answers is asked what a parked run waits for: a prompt in a terminal, a
// fixed answer in a test. It returns the signal's payload as JSON, or
// ErrWaiting for "no answer now".
func Answers(fn func(ctx context.Context, w Waiting) ([]byte, error)) InlineOption {
	return inlineFunc(func(r *inlineRun) { r.answers = fn })
}

// Clock sets the clock every timer counts from, but for the Timeout of a Do or
// Run, which is real time. A clock.Setter, as clock.Fake
// is, is moved forward instead of slept on.
func Clock(c clock.Clock) InlineOption { return inlineFunc(func(r *inlineRun) { r.clock = c }) }

// Observe shows every record and every change of status, as it is saved.
func Observe(o Observer) InlineOption {
	return inlineFunc(func(r *inlineRun) { r.observers = append(r.observers, o) })
}

// Hook runs h before and after every real try of a call (Do, Run); the first
// Before runs first, its After last. Hooks are watch-only.
func Hook(h Hooks) InlineOption {
	return inlineFunc(func(r *inlineRun) { r.hooks = append(r.hooks, h) })
}

// WithErrors gives the run the host's error codes.
func WithErrors(t *ErrorCodes) InlineOption { return inlineFunc(func(r *inlineRun) { r.codes = t }) }

// Grace is how long a stopped pass waits for its goroutines, five seconds by
// default.
func Grace(d time.Duration) InlineOption { return inlineFunc(func(r *inlineRun) { r.grace = d }) }

// RunIDOf names the run. With the id of a saved run it continues that run as
// it stands, given the same input; one that failed, at a call, before any or as
// a plain job, answers with that failure. A corrected input is a new run
// (ErrKeyConflict). The id follows the run key rules, or is one the library
// made.
func RunIDOf(id RunID) InlineOption { return inlineFunc(func(r *inlineRun) { r.id = id }) }

// ResetFrom starts the next attempt of the run RunIDOf names from one of its
// calls ("charge#0"), from "~start", or from "~body" for a plain job: what
// came before stays, and everything from there runs again. A Do with the same
// input sends its old key, unless it was declined; a Run sends a new one, and a
// call without a key is simply made again. journal.PlanReset shows which, before
// the reset.
//
// Once something of the run was given back, or may have been (a charge and its
// refund), a reset that would go back over it changes nothing and returns ErrMisuse, a
// *journal.ForwardError whose Ways say how to go on.
func ResetFrom(key string) InlineOption { return inlineFunc(func(r *inlineRun) { r.reset = key }) }

// NextKey gives the named calls of a ResetFrom a new key, so what they did is
// done again: once a provider shows that a charge was given back, or to accept
// that a new child repeats what stands of the old one. An item of a Spawn is
// named by the call and the item ("payouts#0/9f3a#0"). Every run below the child
// that a new one replaces is asked to stop first, one started with Detach too.
func NextKey(calls ...string) InlineOption {
	return inlineFunc(func(r *inlineRun) { r.nextKey = append(r.nextKey, calls...) })
}

// inlineRun is RunInline's host: one process, children one after another.
type inlineRun struct {
	store     journal.InlineStore
	codec     Codec
	durable   bool
	dry       bool
	answers   func(context.Context, Waiting) ([]byte, error)
	clock     clock.Clock
	observers []Observer
	hooks     []Hooks
	hookBug   atomic.Pointer[any] // the first panic of a hook, raised once the run is settled
	codes     *ErrorCodes
	grace     time.Duration
	id        RunID
	reset     string
	nextKey   []string
	caller    context.Context // RunInline's own: a detached child outlives its parent's pass
}

// inTest reports whether this program is a test binary. There the goroutine
// check runs on every call: it costs microseconds and finds a saved call made
// from a goroutine the pass did not start, every time.
func inTest() bool { return flag.Lookup("test.v") != nil }

// RunInline runs a flow in this process with no engine: a test, a script, a
// command. It returns the flow's output, or a *RunError with the run's ref:
// failed, changed, cancelled, or waiting (ErrWaiting) when the run parked and
// nothing here can wake it. Spawn's children run one after another.
//
// A sleep holds the calling goroutine, unless the run has a Store: then it
// parks, and a later RunInline with its id continues it. A retry's backoff is
// always waited for.
func RunInline[In, Out any](ctx context.Context, fl Flow[In, Out], in In, opts ...InlineOption) (Out, error) {
	var zero Out
	r := &inlineRun{clock: clock.Real{}, codec: jsonCodec{}}
	for _, o := range opts {
		o.inlineOpt(r)
	}
	if ctx.Value(journal.FlowMarker{}) != nil {
		return zero, fmt.Errorf("%w: RunInline with a flow's Ctx: call the flow with Call", ErrMisuse)
	}
	if err := fl.Err(); err != nil {
		return zero, err
	}
	canon, err := canonical(in)
	if err != nil {
		return zero, err
	}
	req, err := r.request(ctx, fl, canon, writerOf[In](fl.Name(), fl.Version()))
	if err != nil {
		return zero, err
	}
	if r.reset != "" {
		if err := r.resetRun(ctx, req); err != nil {
			return zero, err
		}
	}
	if req.Resume, err = r.resumes(ctx, fl, req.Run); err != nil {
		return zero, err
	}
	r.caller = ctx
	end, err := r.drive(ctx, fl, req, deadline{})
	if v := r.hookBug.Load(); v != nil { // the run is settled as it would be without it: the host's bug goes on up
		panic(*v)
	}
	ref := RunRef{Flow: fl.Name(), ID: req.Run}
	switch {
	case err != nil:
		return zero, err
	case end.Status == StatusWaiting:
		return zero, &RunError{Ref: ref, Status: StatusWaiting, Err: fmt.Errorf("%w for %s", ErrWaiting, waitsFor(end.waits))}
	}
	o := Outcome{Status: end.Status, Codes: r.codes}
	if end.Status == StatusDone {
		if o.Output, err = openPayload(ctx, r.codec, end.OutputCodec, CodecInfo{Run: req.Run, RunKey: end.Key, Flow: fl.Name(), Payload: journal.PayloadOutput, Labels: end.Labels}, end.Output); err != nil {
			return zero, fmt.Errorf("the output of run %s: %w", req.Run, err)
		}
	}
	if end.Err != nil {
		o.Error, o.Code, o.Type, o.Call = end.Err.Msg, end.Err.Code, end.Err.Type, end.Err.Call
	}
	return decodeOutcome[Out](ref, o)
}

// resumes reports whether a failed or changed run goes on over what it saved. A
// plain job that failed saved nothing to go on over: it answers with why it
// failed (4.7), but to a body of its version only; another one is refused by
// the store.
func (r *inlineRun) resumes(ctx context.Context, d Definition, run RunID) (bool, error) {
	if r.id == "" || r.dry {
		return false, nil
	}
	v, err := r.store.View(ctx, run)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	failedJob := v.Status == StatusFailed && !slices.ContainsFunc(v.Records, journal.Record.RunsOrWaits)
	return err == nil && !(failedJob && journal.Takes(v.Pin, max(d.Version(), 1), d.UpgradeFrom())), err
}

// request is the first Begin of the run.
func (r *inlineRun) request(ctx context.Context, d Definition, canon []byte, writer string) (journal.BeginRequest, error) {
	req := journal.BeginRequest{Run: r.id, Dry: r.dry, Input: canon, Writer: writer}
	switch {
	case r.reset == "" && len(r.nextKey) > 0:
		return req, fmt.Errorf("%w: NextKey says something about a reset: it needs ResetFrom", ErrMisuse)
	case r.reset != "" && (r.id == "" || r.dry):
		return req, fmt.Errorf("%w: ResetFrom needs RunIDOf, and a rehearsal is never reset", ErrMisuse)
	case r.id != "":
		if err := validRunID(r.id); err != nil {
			return req, err
		}
	}
	if r.dry {
		req.Label, req.Run = string(r.id), journal.NewRunID()
	} else if r.id == "" {
		req.Run = journal.NewRunID()
	}
	if r.store == nil {
		r.store = journal.NewMemoryJournal()
	}
	return req, r.complete(ctx, &req, d)
}

// complete fills what every Begin of a flow says about its body and input,
// which it passes through the codec. The fingerprint of a run that exists is
// compared under that run's own scheme.
func (r *inlineRun) complete(ctx context.Context, req *journal.BeginRequest, d Definition) error {
	req.Flow, req.Version, req.UpgradeFrom, req.KeyHash, req.Now = d.Name(), max(d.Version(), 1), d.UpgradeFrom(), keyHashScheme(r.codec), r.clock.Now()
	scheme := req.KeyHash
	if req.Parent == nil && r.id != "" && !r.dry {
		v, err := r.store.View(ctx, req.Run)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if v.StartFP != "" {
			scheme = schemeOf(v.StartFP)
		}
	}
	var err error
	if req.InputFP, err = fingerprint(ctx, r.codec, scheme, req.Input); err != nil {
		return err
	}
	req.Codec = r.codec.Name()
	req.Input, err = sealPayload(ctx, r.codec, CodecInfo{Run: req.Run, RunKey: req.Key, Flow: req.Flow, Payload: journal.PayloadInput, Labels: req.Labels}, req.Input)
	return err
}

// resetRun starts the run's next attempt under an operator's lease.
func (r *inlineRun) resetRun(ctx context.Context, req journal.BeginRequest) error {
	req.Operator = true
	b, err := r.store.Begin(ctx, req)
	if err != nil {
		return err
	}
	told := b.Changes
	err = r.underLease(ctx, req.Run, b.Lease, nil, nil, func() error {
		changes, err := r.store.Reset(ctx, req.Run, b.Lease, journal.ResetRequest{From: r.reset, NextKey: r.nextKey, Now: r.clock.Now(), Inline: true})
		if err != nil {
			_, _ = r.store.Settle(context.WithoutCancel(ctx), b.Lease, journal.Settlement{Run: req.Run, Abandon: true}) // gives the run back; the reset's error is the one to report
			return err
		}
		told = append(told, changes...)
		return nil
	})
	r.notifyChanges(told)
	return err
}

// stopped is where a driven run stands when nothing here can move it.
type stopped struct {
	journal.Begun
	waits []journal.Waiting
}

// drive runs passes of one run until it stops, or waits for something that
// is not here. by is what its parents leave it.
func (r *inlineRun) drive(ctx context.Context, d Definition, req journal.BeginRequest, by deadline) (stopped, error) {
	req.Inline = true
	for {
		req.Now = r.clock.Now()
		b, err := r.store.Begin(ctx, req)
		if err != nil {
			return stopped{}, err
		}
		if b.Stopping { // it waits for a run of an old attempt, which the store makes known to the parent
			r.notifyChanges(b.Changes)
			return stopped{}, fmt.Errorf("%w: run %s", journal.ErrStopping, req.Run)
		}
		req.Resume, req.Overdue = false, false
		if b.Lease == (journal.Lease{}) {
			r.notifyChanges(b.Changes) // the run itself is in it when the Begin ended it: no pass will say so
			if b.Status != StatusQueued {
				return stopped{Begun: b}, nil
			}
			if going, err := r.wait(ctx, d, journal.View{Status: b.Status, DueAt: b.DueAt, TimeoutFrom: b.TimeoutFrom}, by); err != nil || !going { // a job between tries
				b.Status = StatusWaiting
				return stopped{Begun: b}, err
			}
			req.Overdue = b.DueAt.After(r.clock.Now()) // the wait ended at a Timeout
			continue
		}
		v, err := r.onePass(ctx, d, req, &b, by)
		if err != nil {
			return stopped{}, err
		}
		if v.Status.Stopped() {
			return stopped{Begun: b}, nil
		}
		going, err := r.wait(ctx, d, v, by)
		if err != nil {
			return stopped{}, err
		}
		if !going {
			b.Status = StatusWaiting
			return stopped{Begun: b, waits: v.Waits}, nil
		}
	}
}

// errRunTimeout ends a run whose whole-run Timeout passed: cancelled, and
// timed out.
var errRunTimeout = fmt.Errorf("%w: %w: the whole run's Timeout passed", ErrCancelled, ErrTimeout)

// errParentTimeout ends a child whose parent's Timeout passed.
var errParentTimeout = fmt.Errorf("%w: the Timeout of its parent passed", ErrCancelled)

// deadline is what the parents of an inline child leave it, however deep it
// sits: nothing else here can stop it when their time is over.
type deadline struct {
	wait time.Time // it is not waited for past this
	kill time.Time // it is cancelled at this; never set below a Detach
}

type deadlineKey struct{}

// earlier is the earlier of two times, where zero is never.
func earlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

// pass runs one pass, under the run's own deadline and its parents'.
func (r *inlineRun) pass(ctx context.Context, d Definition, req journal.BeginRequest, b journal.Begun, pid string, by deadline) journal.PassResult {
	cause := errParentTimeout
	if limit := d.definition().timeout; limit > 0 {
		if own := b.TimeoutFrom.Add(limit); by.kill.IsZero() || own.Before(by.kill) {
			by.kill, cause = own, errRunTimeout
		}
		by.wait = earlier(by.wait, by.kill)
	}
	base, cancel := context.WithCancelCause(context.WithValue(ctx, deadlineKey{}, by))
	defer cancel(nil)
	if !by.kill.IsZero() {
		left := by.kill.Sub(r.clock.Now())
		if left <= 0 {
			return journal.PassResult{End: journal.PassCancelled, Err: cause, Saved: r.codes.save(cause)}
		}
		t := r.clock.NewTimer(left)
		defer t.Stop()
		go func() {
			select {
			case <-t.C():
				cancel(cause)
			case <-base.Done():
			}
		}()
	}
	return d.Pass(base, journal.PassRequest{Run: req.Run, Pass: pid, Lease: b.Lease, Journal: r.store, Begun: b, Now: r.clock.Now(),
		Clock: func(context.Context) (time.Time, error) { return r.clock.Now(), nil }, Grace: r.grace, Codes: r.codes, Codec: r.codec, Starter: r, DryRun: r.dry,
		CheckGoroutines: inTest(), Observe: r.observe(), Hooks: r.hooksOf()})
}

// hooksOf gives a pass the host's hooks, each wrapped so that its panic is
// kept for RunInline to raise once the run is settled: hooks are watch-only,
// so the panic changes no outcome (a Before that panicked leaves the ctx as it
// got it).
func (r *inlineRun) hooksOf() []Hooks {
	return watchHooks(r.hooks, func(_ string, _ CallInfo, v any) { r.hookBug.CompareAndSwap(nil, &v) })
}

// onePass runs one leased pass. On success b holds the run as the pass left
// it. Its notices are built in one place from what the store answered, and
// told once the lease is given back (passNotice, below).
func (r *inlineRun) onePass(ctx context.Context, d Definition, req journal.BeginRequest, b *journal.Begun, by deadline) (journal.View, error) {
	run := req.Run
	t := passNotice{d: d, run: run, at: *b, pass: journal.NewPassID(), left: journal.PassGaveBack}
	defer func() {
		if v := recover(); v != nil { // the running notice or host code panicked: the run was given back
			_ = panicIn(func() { r.notifyAll(t.notices(r.codes)) }) // an Observer that panics again: the panic to raise is the first
			panic(v)
		}
		r.notifyAll(t.notices(r.codes))
	}()
	var res journal.PassResult
	var ran bodyRan
	err := r.underLease(ctx, run, b.Lease, &ran, &t.changes, func() error {
		r.notifyChanges(b.Changes) // what the Begin changed: under the guard, so a panic in an Observer gives the run back
		t.started = true
		r.emit(t.withStatus(StatusRunning, nil, r.codes))
		ran = bodyRan{began: true, unsure: true} // until the pass says otherwise
		res = r.pass(ctx, d, req, *b, t.pass, by)
		ran = bodyRan{began: res.Began, unsure: res.BodyUnsure, keyed: res.BodyKeyed}
		set := res.Settlement(run, r.clock.Now())
		if set.Continue != nil {
			set.Continue.Target, set.Continue.ContinueFrom = d.Version(), d.ContinueFrom()
		}
		var err error
		if t.changes, err = r.store.Settle(context.WithoutCancel(ctx), b.Lease, set); err == nil && !set.Abandon {
			t.left, t.asked, t.saved = journal.PassSettled, set.Status, set.Err
		}
		return err
	})
	if res.End == journal.PassLost {
		if ctx.Err() != nil {
			t.left = journal.PassStopped
		}
		return journal.View{}, r.givenBackError(ctx, res)
	}
	if err != nil {
		t.left = failedSettleState(err)
		return journal.View{}, err
	}
	v, err := r.store.View(ctx, run)
	if err != nil {
		return journal.View{}, err
	}
	b.Status, b.Output, b.OutputCodec, b.Err, b.Instance, b.Generation, b.Attempt = v.Status, v.Output, v.OutputCodec, v.Err, v.Instance, v.Generation, v.Attempt
	return v, nil
}

// failedSettleState is how a pass whose ending write failed ended.
func failedSettleState(err error) journal.PassLeft {
	if errors.Is(err, journal.ErrLeaseLost) {
		return journal.PassLeaseLost
	}
	return journal.PassSettleFailed
}

// givenBackError is what a pass that was given back returns: a hook's panic goes on up
// (the run is given back first), a stopped ctx its cause, else the pass's error.
func (r *inlineRun) givenBackError(ctx context.Context, res journal.PassResult) error {
	if hp, ok := res.Err.(hookPanic); ok {
		panic(hp.v)
	}
	if ctx.Err() != nil {
		return causeOf(ctx)
	}
	return res.Err
}

// bodyRan is what a pass that ends early says of its body: that it began, and
// of a plain job's, that no later answer speaks for it (Settlement.BodyUnsure)
// or that it read its key.
type bodyRan struct{ began, unsure, keyed bool }

// underLease runs fn, which ends with the write that ends lease (a Settle, or a
// Reset). When fn does not get there (host code panicked: an Observer, the
// clock, the store) or that write failed, the run is given back first and the
// panic or error goes on, so host code never leaves a run held (hook.go). gave,
// when not nil, gets what that give-back changed, and ran says what a body did;
// nil: the lease is an operator's, which runs none.
func (r *inlineRun) underLease(ctx context.Context, run RunID, lease journal.Lease, ran *bodyRan, gave *[]journal.Change, fn func() error) error {
	ended := false
	defer func() {
		if ended {
			return
		}
		v := recover()
		func() {
			set := journal.Settlement{Run: run, Abandon: true}
			if ran != nil {
				set.BodyUnsure, set.BodyKeyed, set.Unbegun = ran.unsure, ran.keyed, !ran.began
			}
			defer func() { _ = recover() }() // a store that panicked may panic again: the panic to raise is the first
			cs, err := r.store.Settle(context.WithoutCancel(ctx), lease, set)
			if err == nil && gave != nil {
				*gave = cs
			}
		}()
		if v != nil {
			panic(v)
		}
	}()
	err := fn()
	ended = err == nil
	return err
}

// wait does what can be done here about a parked run: an answer, or time. It
// reports whether another pass has something to do.
func (r *inlineRun) wait(ctx context.Context, d Definition, v journal.View, by deadline) (bool, error) {
	now := r.clock.Now()
	if v.Status == StatusQueued && !v.DueAt.After(now) {
		return true, nil
	}
	answered, err := r.answer(ctx, d, v)
	if err != nil || answered {
		return answered, err
	}
	due := v.DueAt
	backoff := v.Status == StatusQueued || slices.ContainsFunc(v.Waits, func(w journal.Waiting) bool { return w.Until.Equal(due) && isBackoff(w) })
	if limit := d.definition().timeout; limit > 0 {
		if end := v.TimeoutFrom.Add(limit); due.IsZero() || end.Before(due) {
			due = end
		}
	}
	if due.IsZero() {
		return false, nil
	}
	if _, moves := r.clock.(clock.Setter); r.durable && !moves && !backoff {
		return false, nil
	}
	if !by.wait.IsZero() && !due.Before(by.wait) {
		return false, r.sleep(ctx, by.wait)
	}
	return true, r.sleep(ctx, due)
}

// isBackoff reports whether a wait is a call between tries, which is waited for
// here, and not a sleep, a signal or a child, which may last for days.
func isBackoff(w journal.Waiting) bool { return w.Kind == journal.KindDo || w.Kind == journal.KindRun }

// answer asks Answers for each signal the run waits for, and keeps the first
// answer.
func (r *inlineRun) answer(ctx context.Context, d Definition, v journal.View) (bool, error) {
	if r.answers == nil {
		return false, nil
	}
	for _, w := range v.Waits {
		if _, own := journal.AddressOf(w.Signal); w.Signal == "" || own {
			continue
		}
		b, err := r.answers(ctx, Waiting{Run: RunRef{Flow: v.Flow, ID: v.Run}, Key: w.Key, Signal: w.Signal, Event: r.lastEvent(ctx, v), Until: w.Until})
		if errors.Is(err, ErrWaiting) {
			continue
		}
		if err != nil {
			return false, err
		}
		if b, err = canonicalJSON(b); err != nil {
			return false, fmt.Errorf("%w: the answer to %s is not JSON: %w", ErrDecode, w.Key, err)
		}
		if err := d.CheckSignal(w.Signal, b); err != nil { // before it is kept: the wait would take it on every pass
			return false, fmt.Errorf("the answer to %s: %w", w.Key, err)
		}
		if b, err = sealPayload(ctx, r.codec, viewInfo(v, "", journal.PayloadSignal), b); err != nil {
			return false, err
		}
		_, err = r.store.Deliver(ctx, v.Run, journal.Record{ID: w.Signal, Output: b, Codec: r.codec.Name(), Writer: "Answers", At: r.clock.Now()})
		if errors.Is(err, ErrRunEnded) { // Answers drove the run to its end itself: read it again
			return true, nil
		}
		return true, err
	}
	return false, nil
}

// lastEvent is the message of the run's latest Event.
func (r *inlineRun) lastEvent(ctx context.Context, v journal.View) string {
	for _, e := range slices.Backward(v.Records) {
		if e.Kind != journal.KindEvent {
			continue
		}
		var line journal.EventLine
		if b, err := openPayload(ctx, r.codec, e.OutputCodec(), viewInfo(v, e.Key, journal.PayloadOutput), e.Output); err == nil && unmarshal(b, &line) == nil {
			return line.Msg
		}
	}
	return ""
}

func viewInfo(v journal.View, key string, what journal.Payload) CodecInfo {
	return CodecInfo{Run: v.Run, RunKey: v.Key, Flow: v.Flow, Key: key, Payload: what, Labels: v.Labels}
}

func (r *inlineRun) sleep(ctx context.Context, t time.Time) error {
	if s, ok := r.clock.(clock.Setter); ok {
		s.Set(t)
		return ctx.Err()
	}
	timer := r.clock.NewTimer(t.Sub(r.clock.Now()))
	defer timer.Stop()
	select {
	case <-timer.C():
		return nil
	case <-ctx.Done():
		return causeOf(ctx)
	}
}

// waitsFor says what a parked run waits for.
func waitsFor(ws []journal.Waiting) string {
	if len(ws) == 0 {
		return "its next try"
	}
	w := ws[0]
	if at, own := journal.AddressOf(w.Signal); own {
		return "the children of " + at.Key
	}
	switch {
	case w.Child != "":
		return "child " + w.Child
	case w.Signal != "":
		return "signal " + w.Signal
	case w.Kind == journal.KindSleep:
		return "its sleep " + w.Key + " until " + w.Until.Format(time.RFC3339)
	}
	return "the next try of " + w.Key
}

// StartChildren implements journal.Starter: each child runs here, one after
// another, and the store delivers its end to the parent. A child that parks
// has not ended, so the parent parks on it too.
func (r *inlineRun) StartChildren(ctx context.Context, req journal.SpawnRequest) error {
	d, ok := req.Child.(Definition)
	if !ok {
		return fmt.Errorf("%w: child %s is not a flow", ErrMisuse, req.Child.Name())
	}
	if len(req.Items) == 0 {
		_, err := r.store.Deliver(ctx, req.Parent, journal.Record{ID: req.Address.GroupSignal(), Output: []byte(`{"Children":[]}`), DeliveryID: req.Address.DoneDelivery(), At: r.clock.Now()})
		return err
	}
	by, _ := ctx.Value(deadlineKey{}).(deadline)
	by.wait, by.kill = earlier(by.wait, req.Until), earlier(by.kill, req.Until)
	if req.Detached { // no end of its parent stops it
		by.kill, ctx = time.Time{}, r.caller
	}
	for i, it := range req.Items {
		size := len(req.Items)
		if req.Call {
			size = 0
		}
		begin := journal.BeginRequest{Run: inlineChildID(req.Child.Name(), it.Key), Key: it.Key, Dry: r.dry, Input: it.Input, Writer: req.Writer, Labels: req.ParentTags,
			ParentLease: req.Lease, LeaseOver: true, // its passes end with this process, so one it finds running is dead
			KeepDone: req.KeepDone, DropSignals: req.DropTaken,
			Parent: &journal.Parent{Run: req.Parent, Address: req.Address.String(), Identity: it.Identity, Index: i, Size: size, Each: req.Each, Counts: req.Counts, Detached: req.Detached}}
		if err := r.complete(ctx, &begin, d); err != nil {
			return err
		}
		if _, err := r.drive(ctx, d, begin, by); err != nil {
			return err
		}
	}
	return nil
}

// DriveChildren implements journal.Driver: nothing else runs a parked child
// here, so each pass of the parent gives it a turn.
func (r *inlineRun) DriveChildren(ctx context.Context, req journal.SpawnRequest) error {
	if len(req.Items) == 0 {
		return nil
	}
	return r.StartChildren(ctx, req)
}

// CancelChild implements journal.Starter.
func (r *inlineRun) CancelChild(ctx context.Context, child journal.ChildRef, call journal.Address) error {
	id := inlineChildID(child.Flow, child.Key)
	b, err := r.store.Begin(ctx, journal.BeginRequest{Run: id, Operator: true, Now: r.clock.Now()})
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	told := b.Changes
	err = r.underLease(ctx, id, b.Lease, nil, nil, func() error {
		v, err := r.store.View(ctx, id)
		if err != nil {
			return err
		}
		set := journal.Settlement{Run: id, Status: StatusCancelled, Now: r.clock.Now()}
		set.Abandon = b.Status.Ended() || !v.Parent.Answers(call)
		changes, err := r.store.Settle(ctx, b.Lease, set)
		told = append(told, changes...)
		return err
	})
	r.notifyChanges(told)
	return err
}

// The notices of RunInline (design 6.2.2, rule 4). They are built from what
// the store answered, never from what a pass asked for or a later read, and
// told once no lease is held, so an Observer that panics changes no run: its
// panic is raised after every notice has reached every Observer.

// observe is the run's Observers as one, or nil: each gets every notice, its
// own copy, and the first panic is raised after the last.
func (r *inlineRun) observe() Observer {
	if len(r.observers) == 0 {
		return nil
	}
	return func(o Observed) { r.notifyAll([]Observed{o}) }
}

func (r *inlineRun) emit(o Observed) { r.notifyAll([]Observed{o}) }

// notifyAll hands each notice to each Observer, then raises the first panic.
func (r *inlineRun) notifyAll(ns []Observed) {
	var first any
	for _, o := range ns {
		for _, f := range r.observers { // each its own copy, so one cannot change what the next sees
			c := o
			c.Record = cloneRecord(o.Record)
			if v := panicIn(func() { f(c) }); v != nil && first == nil {
				first = v
			}
		}
	}
	if first != nil {
		panic(first)
	}
}

// panicIn runs fn and answers what it panicked with, nil when it did not.
func panicIn(fn func()) (v any) {
	defer func() { v = recover() }()
	fn()
	return nil
}

// notifyChanges tells of the runs a write changed that no pass speaks for.
func (r *inlineRun) notifyChanges(changes []journal.Change) {
	r.notifyAll(changeNotices(changes, "", r.codes))
}

// changeNotices are one notice for each change but own's.
func changeNotices(changes []journal.Change, own RunID, codes *ErrorCodes) []Observed {
	var out []Observed
	for _, c := range changes {
		if c.Run != own {
			out = append(out, withError(Observed{Run: c.Run, Flow: c.Flow, Version: c.Version, Instance: c.Instance, Generation: c.Generation, Attempt: c.Attempt, Status: c.Status}, c.Err, codes))
		}
	}
	return out
}

// withError sets a notice's error in its saved form, which never quotes a
// payload, with its call and codes.
func withError(o Observed, saved *journal.SavedError, codes *ErrorCodes) Observed {
	o.Err = errorFromSaved(codes, o.Status, saved)
	o.Call, o.Code = callAndCode(codes, o.Err)
	return o
}

// passNotice is what the notices of one pass are built from.
type passNotice struct {
	d       Definition
	run     RunID
	at      journal.Begun // as the pass began it
	pass    string        // the pass's own id, on every notice it sends
	started bool          // the running notice was due: an end must follow
	changes []journal.Change
	left    journal.PassLeft
	asked   RunStatus // with left settled: used only when a store answers no change of the run
	saved   *journal.SavedError
}

// withStatus is a notice of the pass with a status.
func (t *passNotice) withStatus(s RunStatus, saved *journal.SavedError, codes *ErrorCodes) Observed {
	return withError(Observed{Run: t.run, Pass: t.pass, Flow: t.d.Name(), Version: t.d.Version(), Instance: t.at.Instance, Generation: t.at.Generation,
		Attempt: t.at.Attempt, Status: s}, saved, codes)
}

// notices are the pass's end, after its continued notice when it continued as
// new, then every other run its write changed. The end has the status the
// store wrote; a give-back that ended a run asked to cancel is such an end too.
func (t *passNotice) notices(codes *ErrorCodes) []Observed {
	var out []Observed
	c, wrote := journal.Of(t.changes, t.run)
	switch {
	case !t.started:
	case wrote && (t.left == journal.PassSettled || c.Status == StatusCancelled):
		end := t.withStatus(c.Status, c.Err, codes)
		if c.Next != "" {
			going := t.withStatus(journal.RunContinued, nil, codes)
			going.Next = c.Next
			out = append(out, going)
			end.Instance, end.Generation = c.Next, c.Generation+1
		}
		end.Left = journal.PassSettled
		out = append(out, end)
	case t.left == journal.PassSettled:
		end := t.withStatus(t.asked, t.saved, codes)
		end.Left = t.left
		out = append(out, end)
	default:
		out = append(out, Observed{Run: t.run, Pass: t.pass, Flow: t.d.Name(), Version: t.d.Version(), Instance: t.at.Instance, Generation: t.at.Generation,
			Attempt: t.at.Attempt, Left: t.left})
	}
	return append(out, changeNotices(t.changes, t.run, codes)...)
}
