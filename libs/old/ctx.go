package workflow

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ubgo/workflow/journal"
)

// Ctx is the handle a flow body, a Go branch and a helper that makes saved
// calls receive. It is a context.Context, so it passes to any code that takes
// one; only a pass makes a Ctx, so a saved call made with a plain
// context.Context does not compile. A struct that embeds a Ctx is one too, and
// its own values reach the calls.
type Ctx interface {
	context.Context
	flowScope() *scope
}

// flowCtx is the Ctx a pass makes.
type flowCtx struct {
	context.Context
	sc *scope
}

func (c flowCtx) flowScope() *scope { return c.sc }

// Value answers the flow marker, by which a host refuses its own methods.
func (c flowCtx) Value(key any) any {
	if key == (journal.FlowMarker{}) {
		return c.sc
	}
	return c.Context.Value(key)
}

// bodyCtx is what a pass's body stands on: the host's ctx without the state of
// a call the host itself runs in (RunInline inside a Do), whose key is not
// this run's.
type bodyCtx struct{ context.Context }

func (c bodyCtx) Value(key any) any {
	switch key.(type) {
	case callStateKey, compensatesKey:
		return nil
	}
	return c.Context.Value(key)
}

// valuesCtx takes its values from another context and everything else, the
// library's own values included, from the flow's: Deadline, Done and Err are
// the embedded ctx's, and so is the context package's lookup of its cancel
// state, which context.Cause and child contexts use, so neither WithValues nor
// a call hook can change a deadline, a cancellation or its cause.
type valuesCtx struct {
	context.Context
	from context.Context
}

func (c valuesCtx) Value(key any) any {
	switch key.(type) {
	case journal.FlowMarker, callStateKey, compensatesKey:
		return c.Context.Value(key)
	}
	if key == cancelKey { // whatever the other ctx says, even nothing (one built on Background or WithoutCancel)
		return c.Context.Value(key)
	}
	v := c.from.Value(key)
	if v != nil && reflect.TypeOf(v) == cancelState {
		return c.Context.Value(key)
	}
	return v
}

// cancelKey is the context package's own key for its cancel state, which
// context.Cause and every child context look up, learned once by watching
// what context.Cause asks a probe for.
var cancelKey = func() any {
	var key any
	done, cancel := context.WithCancel(context.Background())
	cancel() // context.Cause asks for the key only of a ctx that ended
	context.Cause(keyProbe{Context: done, seen: &key})
	return key
}()

// keyProbe records the key it is asked for.
type keyProbe struct {
	context.Context
	seen *any
}

func (p keyProbe) Value(key any) any { *p.seen = key; return nil }

// cancelState is the type of the context package's cancel state, which a
// cancelable ctx gives for the package's own key.
var cancelState = func() reflect.Type {
	c, cancel := context.WithCancel(context.Background())
	defer cancel()
	return reflect.TypeOf(c)
}()

// WithValues returns a Ctx of the same scope whose values come from from (a
// span a tracer started, a logger), while its deadline, cancellation and
// cancel cause stay the Ctx's own.
func WithValues(ctx Ctx, from context.Context) Ctx {
	sc, ok := scopeIn(ctx)
	if !ok || from == nil {
		return ctx
	}
	return flowCtx{Context: valuesCtx{Context: ctx, from: from}, sc: sc}
}

// scope is one goroutine of a pass that may make saved calls: the body's, or
// a Go branch's.
type scope struct {
	p      *pass
	branch bool
	owner  int64
	busy   atomic.Int32 // calls of this scope running now
	last   *CallRef     // the latest call, for LastCall (p.mu held)
	down   bool         // its goroutine parked (p.mu held)

	// The cancellation and deadline of the Ctx the pass made. A wrapper that
	// replaces them is refused.
	done     <-chan struct{}
	deadline time.Time
}

func newScope(p *pass, ctx context.Context, branch bool) *scope {
	sc := &scope{p: p, branch: branch, done: ctx.Done()}
	sc.deadline, _ = ctx.Deadline()
	return sc
}

// scopeIn asks a Ctx for its scope; false for a nil Ctx, and for a struct
// that embeds a nil one, whose method call panics.
func scopeIn(ctx Ctx) (sc *scope, ok bool) {
	defer func() {
		if recover() != nil {
			sc, ok = nil, false
		}
	}()
	if ctx == nil {
		return nil, false
	}
	sc = ctx.flowScope()
	return sc, sc != nil
}

// scopeOf returns the scope of a live Ctx, refusing every way to hold a
// wrong one.
func scopeOf(ctx Ctx) (*scope, error) {
	sc, ok := scopeIn(ctx)
	if !ok {
		return nil, errNoFlow
	}
	if sc.p.closed.Load() {
		return nil, errPassEnded
	}
	if dl, _ := ctx.Deadline(); ctx.Done() != sc.done || !dl.Equal(sc.deadline) {
		return nil, sc.p.halt(errOverridden)
	}
	return sc, nil
}

// Info returns what is fixed about the run within a generation: its ref,
// flow, version, generation, the pin before, the tick and the labels. It is
// the same on every pass, so a body may branch on it.
func Info(ctx Ctx) RunInfo {
	sc, err := scopeOf(ctx)
	if err != nil {
		return RunInfo{}
	}
	p := sc.p
	labels := make(map[string]string, len(p.run.Labels))
	for k, v := range p.run.Labels {
		labels[k] = v
	}
	return RunInfo{Ref: RunRef{Flow: p.flow, ID: p.req.Run}, Flow: p.flow, Version: p.run.Version, Tick: p.run.Tick, Labels: labels,
		Generation: p.run.Generation, PrevPin: p.run.PrevPin}
}

// Progress publishes a value for people to see (RunInfo.Progress). It is not a
// saved call: only the last value is kept, and it is saved when the pass ends:
// when the run ends, fails or waits. So it shows which step a run waits at. The pause
// before a call is tried again is such a wait: a flow that says "paying" and then charges
// shows it while the bank is down. A value set before a long call is not seen until that
// call is over, or its try failed, and the run waits or ends. A value that does not
// encode, or holds a string that is not valid UTF-8, is an error and is not shown.
func Progress(ctx Ctx, v any) error {
	sc, err := scopeOf(ctx)
	if err != nil {
		return err
	}
	p := sc.p
	b, err := encodeResult(v)
	if err != nil {
		return fmt.Errorf("progress: %w", err)
	}
	b, err = p.seal("", journal.PayloadOutput, b, 0)
	p.mu.Lock()
	defer p.mu.Unlock()
	if isGiveBack(err) { // the codec cannot work now: people see the value before, and the run goes on
		return nil
	}
	if err != nil {
		return err
	}
	p.ending.progress = b
	return nil
}

type (
	callStateKey   struct{}
	compensatesKey struct{}
)

// callState is what a running call's ctx carries: its key, and which runs and signals it
// made, for the keys derived from it.
type callState struct {
	key  string
	run  RunID       // the run the call is of
	read atomic.Bool // CallKey was asked: the provider can match a repeat
	used atomic.Bool // something was asked for under the key in this try, or may have been
	// several is for the body of a plain job: it read its key more than once, or it
	// started a run or sent a signal, so a no at its end does not speak for all it did.
	several atomic.Bool
	dry     bool
	hash    func(context.Context, []byte) (string, error)
	mu      sync.Mutex
	started map[string]bool         // by key and run: the runs that Start gave this try
	sent    map[string]map[int]bool // by what is sent: the numbers of the sends under way or kept
}

// contentHash is what a derived key has of the content it stands for.
func (c *callState) contentHash(ctx context.Context, canon []byte) (string, error) {
	c.used.Store(true)
	h, err := c.hash(ctx, canon)
	if err != nil {
		return "", err
	}
	return h[:hashDigits], nil
}

// startKey is the key of a start with no Key. It has no count: a start made again may follow
// one that the host refused, one whose reply was lost, or one that a rolled back transaction
// took away, and of the last nobody tells the library.
func (c *callState) startKey(ctx context.Context, flow string, canon []byte) (string, error) {
	h, err := c.contentHash(ctx, canon)
	if err != nil {
		return "", err
	}
	return derivedKey(c.key, "start", flow, h, 0), nil
}

// tookRun notes that a start under key gave this try the run id, and reports whether it is
// the first one that did.
func (c *callState) tookRun(key string, id RunID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started == nil {
		c.started = map[string]bool{}
	}
	slot := key + " " + string(id)
	was := c.started[slot]
	c.started[slot] = true
	return !was
}

// startSignalID is the delivery id of the signal d of the start of flow under key. It has no
// count, for the reason startKey has none.
func (c *callState) startSignalID(ctx context.Context, flow, key string, d Delivery) (string, error) {
	h, err := c.deliveryHash(ctx, RunRef{Flow: flow, Key: key}, d)
	if err != nil {
		return "", err
	}
	return derivedKey(c.key, "signal", d.Signal, h, 0), nil
}

// sendID is the delivery id of a send of d to the run that to names, and the function that
// hears whether the host took it. Two equal sends that the host took are two signals. One that
// came back with an error gives its number back, so that the send made again is the same
// signal. Sends may run side by side, so the smallest free number is next.
func (c *callState) sendID(ctx context.Context, to RunRef, d Delivery) (id string, answered func(kept bool), err error) {
	h, err := c.deliveryHash(ctx, to, d)
	if err != nil {
		return "", nil, err
	}
	slot := d.Signal + "/" + h
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sent == nil {
		c.sent = map[string]map[int]bool{}
	}
	if c.sent[slot] == nil {
		c.sent[slot] = map[int]bool{}
	}
	n := 0
	for c.sent[slot][n] {
		n++
	}
	c.sent[slot][n] = true
	return derivedKey(c.key, "send", d.Signal, h, n), func(kept bool) {
		if kept {
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.sent[slot], n)
	}, nil
}

// deliveryHash is the hash of d and the run that to names. The run is in it, so a call made
// again finds each send again, in whatever order it comes to its runs and when one of them is
// no longer among them.
func (c *callState) deliveryHash(ctx context.Context, to RunRef, d Delivery) (string, error) {
	if to.ID != "" { // the id names the run, whatever the rest says
		to.Flow, to.Key = "", ""
	}
	target, err := marshal([]string{string(to.ID), to.Flow, to.Key}) // a list, so its parts cannot run together
	if err != nil {
		return "", err
	}
	return c.contentHash(ctx, slices.Concat(target, d.Payload))
}

// hashInCall is hostkit.HashInCall. It is no use of the key, so a body that read its key
// once has still read it once.
func hashInCall(ctx context.Context, b []byte) (string, error) {
	if cs, ok := ctx.Value(callStateKey{}).(*callState); ok {
		return cs.hash(ctx, b)
	}
	if sc, ok := ctx.Value(journal.FlowMarker{}).(*scope); ok {
		return sc.p.body.hash(ctx, b)
	}
	return "", fmt.Errorf("%w: a hash in a call, outside of one", ErrMisuse)
}

// callCtx is the plain context a call's function gets: the flow's values and
// cancellation, the call's state, and no flow marker, since inside a call the
// code talks to the world like any program.
type callCtx struct {
	context.Context
	cs *callState
}

func (c callCtx) Value(key any) any {
	switch key.(type) {
	case journal.FlowMarker, compensatesKey:
		return nil
	case callStateKey:
		return c.cs
	}
	return c.Context.Value(key)
}

// CallKey returns the idempotency key of the call running on ctx, to send to
// an outside API. In a Do it names the request: the call's id, its input and
// how many equal requests came before, so every try, every worker and every
// reset with the same input sends the same key, and a corrected input a new
// one. After a definite no ([Permanent]), and for a call that a reset names in NextKey, a
// reset sends a new key for the same input too. So does the same Do made once more by the
// body, as in a loop that tries again: use Retry for that.
//
// The key is about 60 bytes, more with a longer id, and the first half is the
// same for every call of the run: never cut it, send a hash of all of it to a
// provider that takes less. In a Run, which has no input, it is new at each reset.
// ok is false outside a flow.
//
// In a plain job's body, outside any call, it is the job's one key, so it is for one
// request: a provider that gets two under one key takes the second for a repeat. Make
// each a Do, so each has a key and an answer of its own. After a body read the key twice,
// a [Permanent] at its end is no clear no: nobody knows which of the two it speaks for.
// A body that reads the key may not make a saved call that runs or waits after.
func CallKey(ctx context.Context) (string, bool) {
	if cs, ok := ctx.Value(callStateKey{}).(*callState); ok {
		cs.read.Store(true)
		cs.used.Store(true)
		return cs.key, true
	}
	if sc, ok := ctx.Value(journal.FlowMarker{}).(*scope); ok {
		cs, err := sc.p.asJob(keyRead)
		if err != nil {
			return "", false
		}
		return cs.key, true
	}
	return "", false
}

// keyRead is what a body did that read its key.
const keyRead = "CallKey"

// asJob lets a body act as one call, under the body key: only while it is a
// plain job, and once it did, it stays one. Which pass it is never decides,
// so the same code never works once and fails later.
func (p *pass) asJob(what string) (*callState, error) {
	if p.closed.Load() {
		return nil, errPassEnded
	}
	p.mu.Lock()
	flow := p.flowCall
	var owed error
	if flow == "" {
		p.jobUse = what
		owed = p.checkOwed(journal.FromBody, "", journal.Record{Key: journal.FromBody, Request: p.body.key}) // a job now, and a flow when it gave something back
	}
	p.mu.Unlock()
	if flow != "" {
		return nil, p.halt(fmt.Errorf("%w: %s in a flow's body after its call %s: it is not a saved call, so every pass would make it again (start a run with Spawn or Call; send, start or read CallKey inside a Do or Run)", ErrMisuse, what, flow))
	}
	if owed != nil {
		return nil, p.halt(fmt.Errorf("%w: %w", ErrChanged, owed))
	}
	if p.req.Replay { // the history of a plain job says nothing about what its body asked a host
		return nil, p.halt(&journal.ReplayEnd{Key: what, Kind: journal.KindBody})
	}
	if p.body.dry { // a plain job's body has no dry form: a rehearsal never runs it for real
		return nil, p.halt(Permanent(fmt.Errorf("%w: %s in the body of a plain job: its body is its one call, which has no dry form", ErrNoDryRun, what)))
	}
	if what != keyRead || p.body.read.Swap(true) {
		p.body.several.Store(true)
	}
	return p.body, nil
}

// hostCall classes a host call by its ctx. Inside a call it returns the
// call's state; with a job body's Ctx, the body's; outside any flow, nil. A
// flow's Ctx is refused for every other host call.
func hostCall(ctx context.Context, what string, job bool) (*callState, error) {
	if ctx == nil {
		return nil, fmt.Errorf("%w: %s with a nil context", ErrMisuse, what)
	}
	cs, _ := ctx.Value(callStateKey{}).(*callState)
	if sc, ok := ctx.Value(journal.FlowMarker{}).(*scope); ok {
		if !job {
			return nil, sc.p.halt(fmt.Errorf("%w: %s with a flow's Ctx: it is not a saved call, so every pass would make it again (make it inside a Do or Run)", ErrMisuse, what))
		}
		var err error
		if cs, err = sc.p.asJob(what); err != nil {
			return nil, err
		}
	}
	if cs != nil && cs.dry {
		return nil, fmt.Errorf("%w: %s inside a dry run", ErrNoDryRun, what)
	}
	return cs, nil
}

// CallRef names one saved call of this run. Only the library makes one.
type CallRef struct {
	run    RunID
	key    string
	kind   journal.Kind
	undoes string // the call it was made to undo, "" for none
}

// Key is the call's key, "charge#0".
func (c CallRef) Key() string { return c.key }

// LastCall returns the saved call made most recently on ctx's goroutine in
// this pass (Do, Run, Call or Spawn), also when it failed, and false when there is
// none. So after a charge that failed, and nobody knows whether it was done, it names that
// charge for [Compensating]. It is the same on every pass.
func LastCall(ctx Ctx) (CallRef, bool) {
	sc, err := scopeOf(ctx)
	if err != nil {
		return CallRef{}, false
	}
	sc.p.mu.Lock()
	defer sc.p.mu.Unlock()
	if sc.last == nil {
		return CallRef{}, false
	}
	return *sc.last, true
}

// Compensating returns a Ctx of the same scope whose saved calls are recorded as giving
// back all that the call c names did. A reset reads the link: once a compensation is done,
// or may be, no reset makes the effect again, and none forgets that it was given back. It
// changes nothing about how calls run.
//
// A refund of a part, such as half of the rent for a late cancel, is not a compensation: make
// it an ordinary Do. The link means all of it: one linked call that is done speaks for the
// whole effect, also when another one for it was refused. So with the link, undo.Run takes the
// whole charge for given back, and the other half stays with you. Without it, let the Undo of
// the charge give back what is left of it, and let the Undo of the refund return nil: the
// program in examples/undo does. For a refund that one run made by way of exception, "What it
// cannot undo" of package undo names undo.Skip. A refund of all in several parts belongs in one
// action, which returns an error until all of it is back.
//
// The cancel of a booking whose seller keeps a fee by a rule of its own is a compensation:
// the booking is gone and nothing more will ever come back. The link says that nothing is
// left to give back, not that all the money came.
//
// After a call that failed with nobody knowing, the refund must give back all that its tries
// may have made, not one of them; the library takes it at its word. A try that ran out of
// time may still do its work after the refund, so that refund must also stop what comes later.
// The body has no receipt then, and cannot read the [CallKey] of that call. So put a reference
// of your own into the input of the charge and send it along: the refund asks the provider by
// it. Take it from the flow's input or a saved call: one made in the body is new at each pass.
// After a [NextKey] two charges have that reference: see there.
//
// Never change a compensation of which nobody knows what became: only the same one may be
// sent again, with the same input, the same action by name, and still Keyed. Another
// provider never saw the key and would pay a second time, so the run stops as changed
// before anything is sent. An action that only got a new name keeps the old one until such
// runs are over. A call that is still at work when new code gives it another link, or
// none, stops the run as changed too; one that is over keeps the link it was saved with.
//
// A child that could not give back must return an error: a Call on it counts once its
// child ends done, also when the child found the work undone already and changed nothing.
// A Do or Run that is ReadOnly or NoEffect, and a wait, gives nothing back and does not
// count, so a flow may look first and refund after it. A flow that finds by such a look
// that the work is undone already must still say so: with a Call of a child that looks and
// ends done, or a Do that is not ReadOnly. With the look alone a run that ends on a
// permanent error says that it may still stand, and undo.Run undoes the work once more.
//
// A flow that gives several things back decides what a failure among them does:
//
//   - It stops there and returns the error. A reset from the failed call then makes
//     that one and those after it. When nobody knows what became of the failed one, a
//     reset makes it again only if its action is Keyed. Until then nothing more is
//     given back. In a child of a [Spawn] no such reset may be left, see below.
//   - It goes on with the others and joins the errors. When a later one is done, no reset
//     can repair the run, since it would give that one back twice. Cancel the run and call
//     undo.Run (package undo): it gives back what is left, and passes over what a linked
//     call gave back. While nobody knows what became of the failed one, it refuses: ask the
//     provider, and name the effect in undo.Skip when it is back.
//
// A loop waits at a call that is tried again, so one provider that is down keeps the rest. To
// let none wait for another, give each its own branch of [Go] and each Do a [Timeout], since a
// branch tries again only when every call under way has answered. Make Compensating from the
// Ctx of that branch (a [CallRef] from outside it is right there), then Get them all and join
// the errors: see the example. They go out in any order, so which of them a reset takes for
// later is chance: when one has failed, take undo.Run. A branch makes no [Call], so for
// children the loop is all there is.
//
// Some settings are right alone and wrong together. The table "What goes together" of
// docs/concepts/giving-back.md has them, with what to do instead. These are all that lose
// money or leave it with the wrong side:
//
//   - A long Until needs an action that looks first what is back already: a provider forgets a
//     key, often after a day, and then the same key pays again.
//   - A run that is cancelled gives nothing back, also by its own [Timeout], by that of a [Call]
//     or by a parent that ends. So give a time limit to each Wait and each Do, not to the run.
//   - LimitBy needs [ReleaseWhileWaiting] beside a long Until: a few refunds that fail would
//     keep all others out.
//   - An Until that is worked out as a rest of a time must not be 0, which means no limit with
//     Attempts. Without them it is refused, or gives one try when the policy has nothing else.
//     Give -1.
//   - A pause, or a hold of one key with Engine.SetLimit, that is longer than the Until: a call
//     that had its first try fails after it with no other one. Reset it from that call.
//   - A refund under a long Until that gets no answer is waiting and not failed for weeks. Let
//     a Hook of the engine tell somebody at the tenth try, and at a clear no.
//
// To charge again after a refund, make an ordinary call: a CallRef of a call that was
// itself made on such a Ctx fails the run with ErrMisuse, since an effect and what undid
// it are a pair, never a chain. So does one of another run, of a call this pass has not
// made, or of a Spawn.
//
// The children of a Spawn each undo their own work when they fail. To give back the work
// of one that is done, make an ordinary Call or Do for it, with a reference of your own in
// its input. The run does not know what that call is for: its error still says "may still
// stand", and a reset may go back over it. For undo.Run, name in undo.Skip both that call
// and the work it gave back: with the call alone, the work is given back a second time.
//
// A child of a Spawn that fails in the middle of giving back can be reset alone only until the
// parent took the end of the group ([Group.Done]). After that, when it gave something back
// already or may have, no reset finishes its work, neither of the child nor of the parent from
// the Spawn. So do not let it fail soon: give these calls a [Retry] with a long Until, and let
// the parent wait for it. If it failed all the same, call undo.Run when all of them have
// stopped: on that child for its work alone, or on the parent, which also gives back what the
// parent did. It passes over what was given back. While nobody knows whether the failed one
// worked, it undoes nothing and names it: ask the provider, give it back by hand if it still
// stands, and name it in undo.Skip. ExampleRun_childHalfGivenBack of package undo shows a clear
// no.
//
// To give back several items, make each a Call. A Spawn made on it, or on a Ctx derived
// from it, fails the run with ErrMisuse before anything starts: it is saved as done once
// its children exist, which says nothing about what they undid.
//
// A flow that must answer while a charge is tried again needs that Spawn (see package
// update), and so has no link. Then make the key of the refund from the id of the charge
// ("refund-ch_1"), not from CallKey, both in the flow and in the Undo of package undo: the
// provider takes them for one request, whoever gives the money back, for as long as it
// remembers a key.
func Compensating(ctx Ctx, c CallRef) Ctx {
	sc, err := scopeOf(ctx)
	if err != nil {
		return ctx
	}
	p := sc.p
	p.mu.Lock()
	made := c.run == p.req.Run && p.history.reached[c.key]
	p.mu.Unlock()
	if !made {
		_ = p.halt(fmt.Errorf("%w: Compensating names call %q, which this pass of run %s has not made", ErrMisuse, c.key, p.req.Run))
	}
	if c.kind == journal.KindSpawn {
		_ = p.halt(fmt.Errorf("%w: Compensating names %s, a Spawn: compensate inside each child's own saga, or make each item a Call", ErrMisuse, c.key))
	}
	if c.undoes != "" {
		_ = p.halt(fmt.Errorf("%w: Compensating names %s, which itself undoes %s: a compensation is not undone. Make the new effect as an ordinary call, which a later compensation can undo", ErrMisuse, c.key, c.undoes))
	}
	return flowCtx{Context: context.WithValue(ctx, compensatesKey{}, c.key), sc: sc}
}

// compensates is the key of the call that calls made on ctx undo, "" for none.
func compensates(ctx Ctx) string {
	if _, ok := scopeIn(ctx); !ok {
		return ""
	}
	key, _ := ctx.Value(compensatesKey{}).(string)
	return key
}
