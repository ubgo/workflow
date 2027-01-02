package workflow

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"slices"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// InlineOption is an option of RunInline.
type InlineOption interface{ inlineOpt(*inlineRun) }

type inlineFunc func(*inlineRun)

func (f inlineFunc) inlineOpt(r *inlineRun) { f(r) }

// notInCheck is an option that workflowtest.Check cannot run a flow with.
type notInCheck struct {
	inlineFunc
	why string
}

// NotInCheck says what the option is and what to do. Check asks for it by this method.
func (o notInCheck) NotInCheck() string { return o.why }

const checksRun = "the run and its store are Check's own: use RunInline"

// Store keeps the run's journal in s, a filestore for example, so a later
// RunInline with the same RunIDOf continues it. Without it the journal is in
// memory and gone when RunInline returns.
//
// Payloads go through the store's codec: JSON, or the one journal.WithCodec
// gave it. A nil store is ErrMisuse: the run would be gone, and look kept.
func Store(s journal.InlineStore) InlineOption {
	return notInCheck{func(r *inlineRun) {
		if s == nil {
			r.bad = fmt.Errorf("%w: Store with no store: leave it out to keep the run in memory", ErrMisuse)
			return
		}
		r.store, r.durable, r.codec = s, true, codecOr(journal.CodecOf(s))
	}, "Store: " + checksRun}
}

// DryRun rehearses the flow: Do runs the action's own DryRun, or the action
// itself when it only reads, and anything else fails with ErrNoDryRun. A
// rehearsal is always a run of its own, never resumed and never found by a
// real run; with RunIDOf, the name is only its label. It sleeps for nothing, and at a
// wait for a signal that Answers gives no answer to it ends with ErrWaiting, whatever
// the Timeout of the wait is: answer each signal to rehearse what comes after it. Only
// beside a call that is between two tries, whose backoff is waited for, may a wait run
// into its Timeout first.
func DryRun() InlineOption {
	return notInCheck{func(r *inlineRun) { r.dry = true }, "DryRun: " + checksRun}
}

// Answers is asked what a parked run waits for: a prompt in a terminal, a
// fixed answer in a test. It returns the signal's payload as JSON, or
// ErrWaiting for "no answer now". A nil function answers nothing.
//
// The answer counts for the wait that was asked about and for no other. When the run went
// on while the function thought, since somebody else answered or the time was over, the
// answer is dropped, and the function is asked again about what the run waits for now.
func Answers(fn func(ctx context.Context, w Waiting) ([]byte, error)) InlineOption {
	return inlineFunc(func(r *inlineRun) { r.answers = fn })
}

// Clock sets the clock every timer counts from, but for the Timeout of a Do or
// Run, which is real time. A clock.Setter, as clock.Fake is, is moved forward
// instead of slept on. nil keeps the clock there is.
func Clock(c clock.Clock) InlineOption {
	return inlineFunc(func(r *inlineRun) {
		if c != nil {
			r.clock = c
		}
	})
}

// Observe shows every record and every change of status, as it is saved. In a flow with
// branches it may be called by several goroutines at once (see Observer). A nil function
// is skipped.
func Observe(o Observer) InlineOption {
	return inlineFunc(func(r *inlineRun) {
		if o != nil {
			r.observers = append(r.observers, o)
		}
	})
}

// Hook runs h before and after every real try of a call (Do, Run); the first
// Before runs first, its After last. Hooks are watch-only.
func Hook(h Hooks) InlineOption {
	return inlineFunc(func(r *inlineRun) { r.hooks = append(r.hooks, h) })
}

// WithErrors gives the run the host's error codes. nil is no table.
func WithErrors(t *ErrorCodes) InlineOption {
	return notInCheck{func(r *inlineRun) { r.codes = t }, "WithErrors: give the table with workflowtest.Errors, which the replays read too"}
}

// Grace is how long a stopped pass waits for code that is in no call: the body of a plain
// job, or a branch of [Go] that computes or is blocked. A call is waited for until it
// returns. As long is also how long a pass in which no call and no codec or store
// works may stand still before it counts as stuck. 0 or less is the default, five seconds.
//
// A body that is over waits without an end for a branch that stands still, since the branch may
// compute: end it on every way out (see [Go]), or end the ctx of RunInline.
func Grace(d time.Duration) InlineOption { return inlineFunc(func(r *inlineRun) { r.grace = d }) }

// RunIDOf names the run. With the id of a saved run it continues that run as
// it stands, given the same input; one that failed, at a call, before any or as
// a plain job, answers with that failure. A corrected input is a new run
// (ErrKeyConflict). The id follows the run key rules, or is one the library
// made.
//
// A RunInline inside an action, which may be tried again, needs an id of the work, such as
// "invoice-7", and a [Store] that is still there at the next try. With one of them missing
// each try is a new run whose calls send new keys, and what the first try charged is
// charged again. A [Call] of the flow needs neither.
func RunIDOf(id RunID) InlineOption {
	return notInCheck{func(r *inlineRun) { r.id = id }, "RunIDOf: " + checksRun}
}

// ResetFrom starts the next attempt of the run RunIDOf names from one of its
// calls ("charge#0"), from "~start", or from "~body" for a plain job: what
// came before stays, and everything from there runs again. A Do with the same
// input sends its old key, unless it was declined; a Run sends a new one, and a
// call without a key is simply made again. journal.PlanReset shows which, before
// the reset.
//
// Once something of the run was given back, or may have been (a charge and its
// refund), a reset that would go back over it changes nothing and returns ErrMisuse, a
// *journal.ForwardError whose Ways say how to go on. So does one that would keep what
// undo.Run gave back.
func ResetFrom(key string) InlineOption {
	return notInCheck{func(r *inlineRun) { r.reset = key }, "ResetFrom: " + checksRun}
}

// NextKey gives the named calls of a ResetFrom a new key, so what they did is
// done again: once a provider shows that a charge was given back, or to accept
// that a new child repeats what stands of the old one. An item of a Spawn is
// named by the call and the item ("payouts#0/9f3a#0"). Every run below the child
// that a new one replaces is asked to stop first, one started with Detach too.
//
// A no to the new request says nothing of what the replaced key did: the flow may hear
// IsPermanent while the older charge stands. So settle that one before the reset.
// A reference of your own that is made from the flow's input is the same for both: a refund
// that asks the provider by it may give both back, the run knows of one, and undo.Run then
// gives the older one back once more. If that may have happened, ask the provider, and name
// the older one in undo.Skip.
func NextKey(calls ...string) InlineOption {
	return notInCheck{func(r *inlineRun) { r.nextKey = append(r.nextKey, calls...) }, "NextKey: " + checksRun}
}

// inlineRun is RunInline's host: one process, children one after another.
type inlineRun struct {
	bad       error // an option that cannot be meant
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
// nothing here can wake it. Spawn's children run one after another. The output of a
// run that was done already is read as Handle.Result does.
//
// A sleep holds the calling goroutine, unless the run has a Store: then it
// parks, and a later RunInline with its id continues it. A retry's backoff is
// always waited for, and with it a sleep that is over before it.
//
// When ctx ends, the pass stops, and the run still saves where it stands: each call of the
// store or the codec has ten seconds more. One that does not answer by then is given up, and
// RunInline returns; what it did not save is made known by the next RunInline of the run, as
// after a crash. A store that does not watch its own ctx holds RunInline until it answers.
//
// Any other error says nothing of what the run did, such as one of the store, of the codec
// or of ctx: a charge may stand. So IsPermanent is false for it, whoever marked it.
//
// A nil option is skipped, here and in every other call of this package.
func RunInline[In, Out any](ctx context.Context, fl Flow[In, Out], in In, opts ...InlineOption) (Out, error) {
	out, err := runInline(ctx, fl, in, opts)
	return out, untold(err)
}

func runInline[In, Out any](ctx context.Context, fl Flow[In, Out], in In, opts []InlineOption) (Out, error) {
	var zero Out
	r := &inlineRun{clock: clock.Real{}, codec: jsonCodec{}}
	for o := range given(opts) {
		o.inlineOpt(r)
	}
	if r.bad != nil {
		return zero, r.bad
	}
	if err := hostkit.CheckCodec(r.codec); err != nil {
		return zero, err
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
	if _, err := fl.LimitKeys(canon); hostkit.IsLimitKeyError(err) {
		return zero, err
	}
	r.caller = ctx
	if r.durable {
		r.store, r.codec = hostkit.PatientStore(ctx, r.store), hostkit.PatientCodec(ctx, r.codec)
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
		if o.Output, err = openPayload(ctx, r.codec, end.OutputCodec, CodecInfo{
			Run:     req.Run,
			RunKey:  end.Key,
			Flow:    fl.Name(),
			Payload: journal.PayloadOutput,
			Labels:  end.Labels,
		}, end.Output); err != nil {
			return zero, fmt.Errorf("the output of run %s: %w", req.Run, err)
		}
	}
	if end.Err != nil {
		o.Error = end.Err.Msg
		o.Code = end.Err.Code
		o.Type = end.Err.Type
		o.Call = end.Err.Call
	}
	return decodeOutcome[Out](ref, o)
}

// resumes reports whether a failed or changed run goes on over what it saved. A
// plain job that failed saved nothing to go on over: it answers with why it
// failed, but to a body of its version only; another one is refused by the
// store.
func (r *inlineRun) resumes(ctx context.Context, d Definition, run RunID) (bool, error) {
	if r.id == "" || r.dry {
		return false, nil
	}
	v, err := r.store.View(ctx, run)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	err = cutOff(ctx, err)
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
	req.Flow = d.Name()
	req.Version = max(d.Version(), 1)
	req.UpgradeFrom = d.UpgradeFrom()
	req.KeyHash = keyHashScheme(r.codec)
	req.Now = r.clock.Now()
	scheme := req.KeyHash
	if req.Parent == nil && r.id != "" && !r.dry {
		v, err := r.store.View(ctx, req.Run)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return cutOff(ctx, err)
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
	req.Input, err = sealPayload(ctx, r.codec, CodecInfo{
		Run:     req.Run,
		RunKey:  req.Key,
		Flow:    req.Flow,
		Payload: journal.PayloadInput,
		Labels:  req.Labels,
	}, req.Input)
	return err
}

// resetRun starts the run's next attempt under an operator's lease.
func (r *inlineRun) resetRun(ctx context.Context, req journal.BeginRequest) error {
	req.Operator = true
	b, err := r.store.Begin(ctx, req)
	if err != nil {
		return cutOff(ctx, err)
	}
	told := b.Changes
	err = r.underLease(ctx, req.Run, b.Lease, nil, nil, func() error {
		changes, err := r.store.Reset(ctx, req.Run, b.Lease, journal.ResetRequest{
			From:    r.reset,
			NextKey: r.nextKey,
			Now:     r.clock.Now(),
			Inline:  true,
		})
		if err != nil {
			return cutOff(ctx, err) // underLease gives the run back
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
			return stopped{}, cutOff(ctx, err)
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
			if going, err := r.wait(ctx, d, journal.View{
				Status:      b.Status,
				DueAt:       b.DueAt,
				TimeoutFrom: b.TimeoutFrom,
			}, by); err != nil || !going { // a job between tries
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
	backoff := v.Status == StatusQueued || slices.ContainsFunc(v.Waits, isBackoff)
	if limit := d.definition().timeout; limit > 0 {
		if end := v.TimeoutFrom.Add(limit); due.IsZero() || end.Before(due) {
			due = end
		}
	}
	untimed := v.Status == StatusWaiting && !slices.ContainsFunc(v.Waits, hasTime) && d.definition().timeout <= 0
	if due.IsZero() || untimed { // untimed and due: only for a branch left behind, which a later pass finds blocked again
		return false, nil
	}
	// A rehearsal waits for nobody, nor does it move a clock past a wait: the flow would hear of a
	// timeout that nobody waited for. But beside a call between two tries it goes on with time.
	if _, moves := r.clock.(clock.Setter); (r.dry || r.durable && !moves) && !backoff {
		return false, nil
	}
	if !by.wait.IsZero() && !due.Before(by.wait) {
		return false, r.sleep(ctx, by.wait)
	}
	return true, r.sleep(ctx, due)
}

// isBackoff reports whether a wait is a call between tries, which is waited for
// here, and not a sleep, a signal or a child, which may last for days. Beside a backoff
// those are waited for too, when they are over first: the pass goes on with both.
func isBackoff(w journal.Waiting) bool { return w.Kind == journal.KindDo || w.Kind == journal.KindRun }

// hasTime reports whether a wait ends by itself at some time.
func hasTime(w journal.Waiting) bool { return !w.Until.IsZero() }

// answer asks Answers for each signal the run waits for, and keeps the first
// answer, for the wait it was given to and no other.
func (r *inlineRun) answer(ctx context.Context, d Definition, v journal.View) (bool, error) {
	if r.answers == nil {
		return false, nil
	}
	for _, w := range v.Waits {
		if _, own := journal.AddressOf(w.Signal); w.Signal == "" || own {
			continue
		}
		b, err := r.answers(ctx, Waiting{
			Run:    RunRef{Flow: v.Flow, ID: v.Run},
			Key:    w.Key,
			Signal: w.Signal,
			Event:  r.lastEvent(ctx, v),
			Until:  w.Until,
		})
		if errors.Is(err, ErrWaiting) {
			continue
		}
		if err != nil {
			return false, err
		}
		if !utf8.Valid(b) { // decoding would put U+FFFD in its place, and Send refuses it
			return false, fmt.Errorf("%w: the answer to %s is not valid UTF-8", ErrDecode, w.Key)
		}
		if half := halfPair(b); half != "" {
			return false, fmt.Errorf("%w: the answer to %s holds %s, half of a character", ErrDecode, w.Key, half)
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
		_, err = r.store.Deliver(ctx, v.Run, journal.Record{
			ID:         w.Signal,
			Output:     b,
			Codec:      r.codec.Name(),
			Writer:     "Answers",
			DeliveryID: journal.AnswerID(v.Instance, v.Attempt, w.Key), // nobody held the run while Answers thought
			At:         r.clock.Now(),
		})
		// The run went on meanwhile, or ended: Answers may have driven it itself. Read it
		// again. Refusals do not go round for ever: an answer is refused when somebody else
		// moved the run, or at the deadline by this very clock, where the next pass ends the
		// wait.
		if errors.Is(err, ErrRunEnded) || errors.Is(err, journal.ErrNotWaiting) {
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
		return causeOf(ctx)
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
