package workflow

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// Signal is a typed message from outside into one run.
type Signal[T any] struct {
	name     string
	typeName string
	// A group's own signals: reserved, decoded from package journal's form, and
	// refused with bad when the Spawn did not ask for them.
	internal bool
	decode   func(p *pass, b []byte) (T, error)
	bad      error
}

// NewSignal names a signal and binds its payload type. The name follows the id
// rules; a bad one is refused where it is used.
func NewSignal[T any](name string) Signal[T] { return Signal[T]{name: name} }

// Name is the signal's name.
func (s Signal[T]) Name() string { return s.name }

// TypeName gives the payload type a stable name the author owns. It becomes part of a wait's
// identity, so changing it stops a waiting run; without one the identity is the signal's name
// alone, and renaming or moving the Go type changes nothing. It is UTF-8 with no zero byte, and
// no word of it is "|" alone: a wait of any other is ErrMisuse.
func (s Signal[T]) TypeName(name string) Signal[T] {
	s.typeName = name
	return s
}

func (Signal[T]) payloadType() reflect.Type { return reflect.TypeFor[T]() }

// WaitOption is an option of Wait.
type WaitOption interface{ waitOpt(*waitSettings) }

type waitSettings struct {
	timeout      time.Duration // 0: none; below 0: over at once
	sinceReached bool
}

type sinceReached struct{}

func (sinceReached) waitOpt(s *waitSettings) { s.sinceReached = true }

// SinceReached makes a Wait take only a signal that the store kept after this wait, which it
// saves as soon as the run reaches it. So an approval that came after last month's deadline
// never decides this month's. When a reset makes the wait again, it takes the signal that
// it took the last time, or would have taken had a worker been sooner, and passes over one
// that was too old for it then. With journal.ResetRequest.DropSignals it waits for a new one.
//
// With a [Timeout] below 0, as of a date that passed before a late run came here, a new wait
// takes nothing and ends with ErrTimeout at once: what is there already came before it.
//
// A flow that waits again after a reminder has a second wait: with SinceReached that one
// passes over an answer that came while the reminder was sent. And it takes an answer to the
// question before when that one comes after this wait began. Put what is answered, such
// as the number of the offer, in the signal instead, and wait again when it is another.
func SinceReached() WaitOption { return sinceReached{} }

// Wait takes the oldest kept signal of that name that no wait has taken, or parks the run
// until one arrives, or until its Timeout passes (ErrTimeout). A signal kept at or after
// the deadline never decides the wait, however late the pass runs. The flow lists the
// signal in Accepts. What the wait took, or that it timed out, is saved: every later pass
// gets the same answer. The id may repeat in a loop, and each Wait takes a signal of its
// own.
//
// A signal that comes after the deadline is kept, but this wait never reads it.
// Before you undo something because nobody answered, look once more, with a second
// Wait of the same signal and Timeout(-1): it takes a signal that is there and
// otherwise returns ErrTimeout at once. ErrTimeout of the first wait says only that
// nothing came in time. That is for a fact that stays true when it comes late, such
// as a payment. Where the deadline itself decides, as for an offer that lapses, do
// not look again.
//
// The flow does not learn when the signal was kept. When that matters, let the sender put
// the time in the value.
//
// A sender does not learn whether the signal was in time. When a person must read "too late"
// at once, let a row of the app decide: the handler changes it only while it is open, and
// then sends; after the wait a Do closes the row and returns what it holds.
func Wait[T any](ctx Ctx, id string, s Signal[T], opts ...WaitOption) (T, error) {
	var zero T
	var set waitSettings
	for o := range given(opts) {
		o.waitOpt(&set)
	}
	src := sourceOf(s)
	took, err := awaitSignal(ctx, call{id: id, kind: journal.KindWait, what: src.identity()}, []source{src}, set)
	if err != nil {
		return zero, err
	}
	v, _ := took.value.(T) // a null in a Signal[any] is a nil, which holds no T
	return v, nil
}

// Case is one way a Select ends: On a signal, or OnTimeout.
type Case[R any] struct {
	src     *source
	timeout time.Duration
	run     func(ctx Ctx, v any) (R, error)
}

// On runs fn when this signal is the first to arrive. fn gets the flow's Ctx
// and runs after the decision is saved, so it may make saved calls.
func On[T, R any](s Signal[T], fn func(ctx Ctx, v T) (R, error)) Case[R] {
	src := sourceOf(s)
	return Case[R]{src: &src, run: func(ctx Ctx, v any) (R, error) { x, _ := v.(T); return fn(ctx, x) }}
}

// OnTimeout runs fn when none of the signals arrived within d of the moment
// the Select was first reached. With d of 0 or less it runs at once, unless one
// of the signals is there already. (In a [Timeout], 0 means never.)
func OnTimeout[R any](d time.Duration, fn func(ctx Ctx) (R, error)) Case[R] {
	return Case[R]{timeout: d, run: func(ctx Ctx, _ any) (R, error) { return fn(ctx) }}
}

// timeoutCase stands for an OnTimeout in the identity of a Select. No signal can
// have the name, since validID refuses a "~".
const timeoutCase = "~timeout"

// Select waits for the first of several signals, of different types if need be, and runs
// its case. It is one saved decision, so every later pass runs the same case; the signals
// that lost stay kept. Its identity is the list of its signals, in order, and whether it
// has an OnTimeout. The id may repeat in a loop, and each Select decides anew. The list may
// differ from round to round, such as one case for each group still at work, when it follows
// from saved results: see ExampleSelect_oneCaseForEach.
//
// When several are kept already, as after a time with no worker, it takes the one that was
// kept first, whatever the order of the cases. A signal kept at the deadline of its OnTimeout
// or later does not count, however late the pass runs, and stays kept, as with [Wait].
func Select[R any](ctx Ctx, id string, cases ...Case[R]) (R, error) {
	var zero R
	var sources []source
	var set waitSettings
	var onTimeout *Case[R]
	runs := map[string]func(Ctx, any) (R, error){}
	var what []string
	for _, c := range cases {
		switch {
		case c.src == nil && (onTimeout != nil || c.run == nil):
			return zero, misuse(ctx, fmt.Errorf("%w: Select %s has two OnTimeout cases or an empty one", ErrMisuse, id))
		case c.src == nil:
			onTimeout, set.timeout = &c, c.timeout
			if set.timeout == 0 {
				set.timeout = -1 // over at once: 0 is no timeout
			}
			continue
		case runs[c.src.name] != nil:
			return zero, misuse(ctx, fmt.Errorf("%w: Select %s has two cases on signal %s: use one, and branch inside it", ErrMisuse, id, c.src.name))
		}
		runs[c.src.name] = c.run
		sources = append(sources, *c.src)
		what = append(what, c.src.identity())
	}
	if len(sources) == 0 {
		return zero, misuse(ctx, fmt.Errorf("%w: Select %s waits for no signal", ErrMisuse, id))
	}
	if onTimeout != nil {
		what = append(what, timeoutCase)
	}
	took, err := awaitSignal(ctx, call{id: id, kind: journal.KindSelect, what: strings.Join(what, caseBreak)}, sources, set)
	switch {
	case errors.Is(err, errTimedOut):
		return onTimeout.run(ctx, nil)
	case err != nil:
		return zero, err
	}
	return runs[took.name](ctx, took.value)
}

// source is one signal a wait may take.
type source struct {
	name     string
	typeName string
	typ      reflect.Type
	internal bool
	bad      error
	decode   func(p *pass, codec string, b []byte) (any, error)
}

func sourceOf[T any](s Signal[T]) source {
	src := source{name: s.name, typeName: s.typeName, typ: reflect.TypeFor[T](), internal: s.internal, bad: s.bad}
	src.decode = func(p *pass, codec string, b []byte) (any, error) {
		if s.decode != nil {
			return s.decode(p, b)
		}
		var v T
		err := p.open(codec, "", journal.PayloadSignal, b, &v)
		return v, err
	}
	return src
}

// caseBreak stands between the signals of a Select in what it is saved as, and a reset
// splits it there, so no TypeName has it.
const caseBreak = " | "

// identity is what a wait on it is saved as.
func (s source) identity() string {
	if s.typeName == "" {
		return s.name
	}
	return s.name + " " + s.typeName
}

// check refuses a signal the flow may not wait for.
func (s source) check(p *pass) error {
	if s.bad != nil || s.internal {
		return s.bad
	}
	if err := cmp.Or(validID("signal name", s.name), hostkit.CheckText("the type name of a signal", s.typeName)); err != nil {
		return err
	}
	if strings.Contains(" "+s.typeName+" ", caseBreak) { // it stands behind a space, and the next case behind another
		return fmt.Errorf("%w: the type name of signal %s is %q: a \"|\" alone stands between the signals of a Select", ErrMisuse, s.name, s.typeName)
	}
	t, ok := p.accepts[s.name]
	switch {
	case !ok:
		return fmt.Errorf("%w: %s (add it to the flow's Accepts)", ErrUnknownSignal, s.name)
	case t != s.typ:
		return fmt.Errorf("%w: signal %s is read as %s and accepted as %s", ErrMisuse, s.name, s.typ, t)
	}
	return nil
}

type takenSignal struct {
	name  string
	value any
}

// after is the number, in the store's order, after which a signal must have been kept to count:
// with SinceReached that of the wait. A wait that is not saved yet has every signal before it.
func (set waitSettings) after(found bool, r journal.Record) int64 {
	switch {
	case !set.sinceReached:
		return 0
	case !found:
		return math.MaxInt64
	}
	return r.Seq
}

// errTimedOut tells a Select's own timeout from any other.
var errTimedOut = fmt.Errorf("%w: no signal came in time", ErrTimeout)

// deadline is the time before which a signal must have come to count, zero for
// none. A look (a timeout below zero) ends in the pass that makes it, so for it
// whatever is there counts, also what came in this very moment.
func (set waitSettings) deadline(found bool, wakeAt time.Time) time.Time {
	if !found && set.timeout < 0 {
		return time.Time{}
	}
	return wakeAt
}

// awaitSignal is Wait and Select.
func awaitSignal(ctx Ctx, c call, sources []source, set waitSettings) (takenSignal, error) {
	m, err := resolveCall(ctx, c)
	if err != nil {
		return takenSignal{}, err
	}
	p, r := m.sc.p, m.rec
	for _, s := range sources {
		if err := s.check(p); err != nil {
			return takenSignal{}, p.halt(fmt.Errorf("%s: %w", m.key, err))
		}
	}
	if m.found && r.Status == journal.StatusDone {
		if r.Took == "" {
			return takenSignal{}, fmt.Errorf("%s: %w", m.key, errTimedOut)
		}
		return p.readSignal(m.key, sources, journal.SignalName(r.Took), r.OutputCodec(), r.Output, r.Writer)
	}
	if m.found && p.req.Replay {
		return takenSignal{}, p.park(m.sc)
	}
	now, err := p.clock()
	if err != nil {
		return takenSignal{}, err
	}
	if !m.found {
		r = journal.Record{
			Key:     m.key,
			ID:      c.id,
			Kind:    c.kind,
			Action:  c.what,
			Status:  journal.StatusWaiting,
			Attempt: p.run.Attempt,
			Started: now,
			Reached: now,

			OnChildren: slices.ContainsFunc(sources, func(s source) bool { return s.internal }),
		}
		if set.timeout != 0 {
			r.WakeAt = now.Add(max(set.timeout, 0))
		}
	}
	due := !r.WakeAt.IsZero() && !now.Before(r.WakeAt)
	deadline, after := set.deadline(m.found, r.WakeAt), set.after(m.found, r)
	sig, ok := p.takeSignal(sources, deadline, after)
	if !ok && due { // a signal kept in time, but after this pass read them, still wins
		if err := p.refreshSignals(); err != nil {
			return takenSignal{}, p.halt(err)
		}
		sig, ok = p.takeSignal(sources, deadline, after)
	}
	switch {
	case ok:
		// Decoded before it is taken: a payload that does not fit stops the
		// run with the signal still kept, for a fixed deploy to take.
		t, err := p.readSignal(m.key, sources, sig.ID, sig.OutputCodec(), sig.Output, sig.Writer)
		if err != nil {
			return takenSignal{}, err
		}
		r.Status = journal.StatusDone
		r.Definite = true
		r.Took = sig.Key
		r.Output = sig.Output
		r.OutCodec = sig.OutputCodec()
		r.Writer = sig.Writer
		r.Ended = now
		return t, p.put(r)
	case due:
		r.Status, r.Definite, r.Ended = journal.StatusDone, true, now
		if err := p.put(r); err != nil {
			return takenSignal{}, err
		}
		return takenSignal{}, fmt.Errorf("%s: %w", m.key, errTimedOut)
	case !m.found:
		if err := p.put(r); err != nil {
			return takenSignal{}, err
		}
	}
	waits := make([]journal.Waiting, len(sources))
	for i, s := range sources {
		waits[i] = journal.Waiting{Kind: c.kind, Key: m.key, Signal: s.name, Until: r.WakeAt}
	}
	return takenSignal{}, p.park(m.sc, waits...)
}

// readSignal decodes a signal's payload for the wait at key.
func (p *pass) readSignal(key string, sources []source, name, codec string, payload []byte, writer string) (takenSignal, error) {
	i := slices.IndexFunc(sources, func(s source) bool { return s.name == name })
	if i < 0 {
		return takenSignal{}, p.halt(fmt.Errorf("%w: %s took signal %s, which the code no longer waits for there", ErrChanged, key, name))
	}
	v, err := sources[i].decode(p, codec, payload)
	if err != nil {
		return takenSignal{}, p.halt(p.unreadable(err, fmt.Errorf("%s: %w", key, decodeError("signal "+name, writer, sources[i].typ.String(), err))))
	}
	return takenSignal{name: name, value: v}, nil
}

// takeSignal is history.takeSignal under the pass's lock.
func (p *pass) takeSignal(sources []source, deadline time.Time, after int64) (journal.Record, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.history.takeSignal(sources, deadline, after)
}

// refreshSignals adds the signals the store kept since the pass read them, and forgets
// those withdrawn since, such as the end of a child that was reset alone.
func (p *pass) refreshSignals() error {
	if p.req.Replay {
		return nil
	}
	p.mu.Lock()
	known := map[string]bool{} // a signal that another branch adds during the read is not in this read, and stays
	for _, s := range p.history.signals {
		known[s.rec.Key] = true
	}
	p.mu.Unlock()
	snap, err := p.req.Journal.Snapshot(p.store, p.req.Run)
	if err != nil {
		return asStoreError(err)
	}
	kept := map[string]bool{}
	for _, r := range snap.Records {
		kept[r.Key] = true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.history.signals = slices.DeleteFunc(p.history.signals, func(s keptSignal) bool { return !s.taken && known[s.rec.Key] && !kept[s.rec.Key] })
	for _, r := range snap.Records {
		if r.Kind == journal.KindSignal && !slices.ContainsFunc(p.history.signals, func(s keptSignal) bool { return s.rec.Key == r.Key }) {
			p.history.addSignal(r, false)
		}
	}
	return nil
}

// SendOption is an option of Send and WithSignal.
type SendOption interface{ sendOpt(*Delivery) error }

type sendFunc func(*Delivery) error

func (f sendFunc) sendOpt(d *Delivery) error { return f(d) }

// DeliveryID names a delivery: a second one with the same id to the same run
// is dropped, and Send returns nil. Use the sender's own event id, so a
// redelivered webhook is kept once. It follows the run key rules, and is saved as
// readable text, as a run key is.
//
// An id names one answer and not one question, and never the name of the signal alone. When
// a run asks again, in a second wait for the name or after a reset, a new answer under the id
// of the old one is dropped with nil, and the reset offers the old answer to the new wait. So
// when your own program answers, give each asking a number, put it in the id and in the value,
// and have the flow wait again when the number is another: see Example_placesInATable of
// package engine.
//
// The run remembers the id while it keeps the signal, and then for as long as
// the history of the generation whose wait took it. Only a run that goes on with
// ContinueAsNew on an engine with a Retention forgets one: when that generation
// ended longer ago than the retention. After that the same id is a new signal,
// so set a Retention longer than your sender repeats itself.
func DeliveryID(id string) SendOption {
	return sendFunc(func(d *Delivery) error {
		d.ID = id
		return validRunKey("delivery id", id)
	})
}

// delivery encodes one signal.
func delivery[T any](s Signal[T], v T, opts []SendOption) (Delivery, error) {
	d := Delivery{Signal: s.name, Writer: strings.TrimSpace(fmt.Sprintf("%s %s", reflect.TypeFor[T](), s.typeName))}
	if s.internal {
		return d, fmt.Errorf("%w: signal %s is the library's own: only it sends it", ErrMisuse, s.name)
	}
	if err := validID("signal name", s.name); err != nil {
		return d, err
	}
	var err error
	if d.Payload, err = canonical(v); err != nil {
		return d, fmt.Errorf("signal %s: %w", s.name, err)
	}
	for o := range given(opts) {
		if err := o.sendOpt(&d); err != nil {
			return d, err
		}
	}
	return d, nil
}

// Send delivers a signal to one run, from outside a flow: a handler, a CLI,
// an action. A signal that arrives before the flow waits for it is kept.
//
// Nil means that the signal is kept, not that the flow read it. A flow whose wait
// timed out already may never read it (Wait says how it looks once more). A sender
// that has to know what the flow did asks with update.Ask, which returns the
// flow's reply.
//
// A signal is kept for the next wait of its name, whatever that wait asks about. So when a page
// shows a person one question, and the run may ask another under the same name before the
// answer comes, put what was asked into the value, such as the number of the bill, and have the
// flow wait again when it is another, as ExampleSend_lateAnswer does. A reset does the same: it
// offers the answers that waits took to the waits that are made again, unless
// journal.ResetRequest.DropSignals is set. Each wait counts its Timeout anew: for one end for
// all of them see ExampleTimeout_untilADate.
//
// A run that ended refuses the signal with ErrRunEnded, unless it has one with the
// same DeliveryID already. To address a run by key, start it with KeepKey: without
// it the send is refused with ErrMisuse, since a key that is freed may already
// name a later run. Keep it at every start of the flow: a start that does not, or
// a later one that does, still leaves the key to name another run.
//
// A Send made inside a call with no DeliveryID gets one made from the call, the run as to
// names it, and the payload. So a call that runs again sends it once to each run, in
// whatever order. A reset that goes back over a [Run] sends it a second time, since a Run
// has a new key then: send in a [Do], or give a DeliveryID. Name a run the same way each
// time: by its ID and by its key are two sends. Two equal sends to one run in the same call
// are two signals, unless the first returned an error: then the second is that one made again.
func Send[T any](ctx context.Context, h Host, to RunRef, s Signal[T], v T, opts ...SendOption) error {
	cs, err := hostCall(ctx, "Send", true)
	if err != nil {
		return err
	}
	d, err := delivery(s, v, opts)
	if err != nil {
		return err
	}
	if cs == nil || d.ID != "" {
		return h.Deliver(ctx, to, d)
	}
	id, answered, err := cs.sendID(ctx, to, d)
	if err != nil {
		return err
	}
	d.ID = id
	kept := false
	defer func() { answered(kept) }() // also when a host panics and the action goes on
	err = h.Deliver(ctx, to, d)
	kept = err == nil
	return err
}

// Sleep parks the run until d after the moment the call is first reached, by the host's
// clock. No worker is held meanwhile. With d of 0 or less it goes on at once. The id may
// repeat in a loop, and each Sleep is a pause of its own.
//
// To wait until a date, read the time in a Run with ReadOnly just before, and sleep
// for the difference. Read it again before the next wait: slow work in between, or
// a time with no worker, would make that one late. ExampleTimeout_untilADate has a helper
// for a date that fits Sleep, Timeout and OnTimeout.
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
		r = journal.Record{
			Key:     m.key,
			ID:      id,
			Kind:    journal.KindSleep,
			Status:  journal.StatusWaiting,
			Attempt: p.run.Attempt,
			Started: now,
			WakeAt:  now.Add(max(d, 0)),
		}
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
