package workflow

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"runtime/debug"
	"slices"
	"time"

	"github.com/ubgo/workflow/journal"
)

// Host code inside the core. This file is the one place a pass runs code the
// host gave it: the journal, the codec, the clock, the Observer and the Starter
// are wrapped here once, when the pass is made, and every Before and After runs
// here; inlineRun.underLease guards every lease from Begin to the write that ends
// it. Whatever that code does:
//
//   - a panic becomes a hookPanic (a hook's excepted: hooks are watch-only,
//     so before and after recover it and the call goes on as if the hook were
//     absent; the host reports it): from then on the pass saves nothing, it
//     ends lost (the run is given back with every record saved so far kept,
//     settling nothing), and RunInline raises the panic again once the run is
//     given back, so the host sees its bug and the run's outcome is unchanged;
//   - an error keeps the meaning its interface gives it (a store error gives
//     the run back, a codec error is the codec's, a clock error a store
//     error; a hook has none);
//   - nothing is entered twice: the core runs each try itself, once, and no
//     host code gets a next to call;
//   - a block only holds the run: nothing runs in its place, and the pass's
//     lease and grace decide what happens to a call it holds up.
//
// Author code (actions, Run functions, the body) is not host code.

// hookPanic is a panic of host code during a pass.
type hookPanic struct {
	what  string
	v     any
	stack []byte // where it came from, for the log of a host
}

// Stack is where the host code panicked.
func (h hookPanic) Stack() []byte { return h.stack }

func (h hookPanic) Error() string {
	return fmt.Sprintf("workflow: host code panicked in %s: %s", h.what, panicText(h.v))
}

// host runs one piece of host code for the pass. Its panic is kept as the
// pass's hook panic, the first one winning, and returned as an error. The
// error it returns is read once here, in every way the core reads one, so an
// error whose own method panics is a panic of the host code too. While it runs the
// pass counts as at work, never as stuck.
func (p *pass) host(what string, fn func() error) (err error) {
	defer p.crew.enterHost()()
	defer func() {
		if v := recover(); v != nil {
			hp := hookPanic{what, v, debug.Stack()}
			p.hooked.CompareAndSwap(nil, &hp)
			err = hp
		}
	}()
	if err = fn(); err != nil {
		probeError(err)
	}
	return err
}

// hostPanicked stops the pass once host code panicked: nothing more is saved.
func (p *pass) hostPanicked() error {
	if hp := p.hooked.Load(); hp != nil {
		return p.halt(*hp)
	}
	return nil
}

// guardHost wraps every host interface of the pass. It runs once, in newPass.
func (p *pass) guardHost() {
	if p.req.Journal != nil {
		p.req.Journal = hostJournal{p, p.req.Journal}
	}
	if k, ok := p.codec.(KeyHasher); ok {
		p.codec = hostHasher{hostCodec{p, p.codec}, k}
	} else {
		p.codec = hostCodec{p, p.codec}
	}
	if c := p.req.Clock; c != nil {
		p.req.Clock = func(ctx context.Context) (t time.Time, err error) {
			err = p.host("the clock", func() (e error) { t, e = c(ctx); return e })
			return t, err
		}
	}
	if o := p.req.Observe; o != nil { // a copy, so an Observer that changes what it got changes nothing saved
		p.req.Observe = func(ob Observed) {
			ob.Record = cloneRecord(ob.Record)
			_ = p.host("an Observer", func() error { o(ob); return nil })
		}
	}
	if f := p.req.StandsStill; f != nil {
		p.req.StandsStill = func(over time.Duration, saved *journal.SavedError) {
			_ = p.host("StandsStill", func() error { f(over, saved); return nil })
		}
	}
	if s := p.req.Starter; s != nil {
		h := hostStarter{p, s}
		if d, ok := s.(journal.Driver); ok {
			p.req.Starter = hostDriver{h, d}
		} else {
			p.req.Starter = h
		}
	}
}

// before runs the host's Befores for one try, in order, each with the ctx the
// one before it built. A Before is watch-only: the ctx it returns gives the try
// values only (valuesCtx, as WithValues does), never a deadline or a cancel,
// and its panic is recovered and changes nothing; the host reports it, having
// wrapped its hooks with watchHooks (RunInline and the engine alike).
func (p *pass) before(ctx context.Context, info CallInfo) context.Context {
	for _, h := range p.req.Hooks {
		if h.Before == nil {
			continue
		}
		in := info
		in.Labels = maps.Clone(p.run.Labels)
		var next context.Context
		func() {
			defer func() { _ = recover() }()
			next = h.Before(ctx, in)
		}()
		if next != nil { // never compared with ctx: a ctx type Go cannot compare would panic
			ctx = valuesCtx{Context: ctx, from: next}
		}
	}
	return ctx
}

// after runs the host's Afters for one try, the last first, once, when the try ends
// and before its end is saved or the run parks. isSnoozed says that the call runs
// again after a snooze. Each gets its own copy of the labels; a CallResult holds the
// try's error only in its saved form and no slice the journal keeps. A panic is
// recovered here and changes nothing; the host reports it.
func (p *pass) after(ctx context.Context, info CallInfo, saved *journal.SavedError, isSnoozed bool) {
	// The try's error as it is saved, never the live one. Its code does not say whether the call
	// snoozes: a no around a snooze has the code of both, and fails at once.
	res := CallResult{Err: errorFromSaved(p.codes, StatusFailed, saved), Snoozed: isSnoozed}
	for i := len(p.req.Hooks) - 1; i >= 0; i-- {
		a := p.req.Hooks[i].After
		if a == nil {
			continue
		}
		in := info
		in.Labels = maps.Clone(p.run.Labels)
		func() {
			defer func() { _ = recover() }()
			a(ctx, in, res)
		}()
	}
}

// watchHooks gives a host's hooks to a pass, each wrapped so that its panic
// is recovered there and handed to report (which hook, the call, the value),
// then changes nothing: hooks are watch-only, and a Before that panicked leaves
// the ctx as it got it. RunInline and the engine both wrap their hooks with it
// (the engine through hostkit.WatchHooks), so a hook's panic is treated the
// same on both paths. report must not panic.
func watchHooks(hooks []Hooks, report func(what string, c CallInfo, v any)) []Hooks {
	hs := slices.Clone(hooks)
	for i, h := range hs {
		if b := h.Before; b != nil {
			hs[i].Before = func(ctx context.Context, c CallInfo) (next context.Context) {
				defer reportPanic(report, "Before", c)
				return b(ctx, c)
			}
		}
		if a := h.After; a != nil {
			hs[i].After = func(ctx context.Context, c CallInfo, res CallResult) {
				defer reportPanic(report, "After", c)
				a(ctx, c, res)
			}
		}
	}
	return hs
}

// reportPanic hands a hook's panic, if any, to report.
func reportPanic(report func(what string, c CallInfo, v any), what string, c CallInfo) {
	if v := recover(); v != nil {
		report(what, c, v)
	}
}

// cloneRecord copies every slice, map and pointer of a record, so host code
// that changes what it got changes nothing the pass keeps.
func cloneRecord(r journal.Record) journal.Record {
	r.Canon = bytes.Clone(r.Canon)
	r.Input = bytes.Clone(r.Input)
	r.Output = bytes.Clone(r.Output)
	if r.Err != nil {
		e := cloneSaved(*r.Err)
		r.Err = &e
	}
	if r.TryErrs != nil {
		errs := make([]journal.SavedError, len(r.TryErrs))
		for i, e := range r.TryErrs {
			errs[i] = cloneSaved(e)
		}
		r.TryErrs = errs
	}
	return r
}

func cloneSaved(e journal.SavedError) journal.SavedError {
	e.Type = bytes.Clone(e.Type)
	if e.End != nil {
		end := *e.End
		end.Out, end.Type, end.Labels = bytes.Clone(end.Out), bytes.Clone(end.Type), maps.Clone(end.Labels)
		e.End = &end
	}
	return e
}

type hostJournal struct {
	p *pass
	j journal.Journal
}

func (h hostJournal) Snapshot(ctx context.Context, run RunID) (s journal.Snapshot, err error) {
	err = h.p.host("the journal's Snapshot", func() (e error) { s, e = h.j.Snapshot(ctx, run); return e })
	return s, err
}

func (h hostJournal) Put(ctx context.Context, run RunID, lease journal.Lease, recs ...journal.Record) error {
	return h.p.host("the journal's Put", func() error { return h.j.Put(ctx, run, lease, recs...) })
}

func (h hostJournal) Reset(ctx context.Context, run RunID, lease journal.Lease, req journal.ResetRequest) (cs []journal.Change, err error) {
	err = h.p.host("the journal's Reset", func() (e error) { cs, e = h.j.Reset(ctx, run, lease, req); return e })
	return cs, err
}

func (h hostJournal) Deliver(ctx context.Context, run RunID, sig journal.Record) (cs []journal.Change, err error) {
	err = h.p.host("the journal's Deliver", func() (e error) { cs, e = h.j.Deliver(ctx, run, sig); return e })
	return cs, err
}

func (h hostJournal) Input(ctx context.Context, run RunID, key string) (b []byte, err error) {
	err = h.p.host("the journal's Input", func() (e error) { b, e = h.j.Input(ctx, run, key); return e })
	return b, err
}

type hostCodec struct {
	p *pass
	c Codec
}

func (h hostCodec) Name() (n string) {
	_ = h.p.host("the codec's Name", func() error { n = h.c.Name(); return nil })
	return n
}

func (h hostCodec) Marshal(ctx context.Context, info CodecInfo, v any) (b []byte, err error) {
	err = h.p.host("the codec's Marshal", func() (e error) { b, e = h.c.Marshal(ctx, info, v); return e })
	return b, err
}

func (h hostCodec) Unmarshal(ctx context.Context, info CodecInfo, b []byte, v any) error {
	return h.p.host("the codec's Unmarshal", func() error { return h.c.Unmarshal(ctx, info, b, v) })
}

// hostHasher is a hostCodec over a codec that hashes.
type hostHasher struct {
	hostCodec
	k KeyHasher
}

func (h hostHasher) KeyHashID() (id string) {
	_ = h.p.host("the codec's KeyHashID", func() error { id = h.k.KeyHashID(); return nil })
	return id
}

func (h hostHasher) KeyHash(ctx context.Context, keyID string, b []byte) (out []byte, err error) {
	err = h.p.host("the codec's KeyHash", func() (e error) { out, e = h.k.KeyHash(ctx, keyID, b); return e })
	return out, err
}

type hostStarter struct {
	p *pass
	s journal.Starter
}

func (h hostStarter) StartChildren(ctx context.Context, req journal.SpawnRequest) error {
	return h.p.host("the Starter", func() error { return h.s.StartChildren(ctx, req) })
}

func (h hostStarter) CancelChild(ctx context.Context, child journal.ChildRef, call journal.Address) error {
	return h.p.host("the Starter", func() error { return h.s.CancelChild(ctx, child, call) })
}

// hostDriver is a hostStarter over a Starter that drives children here.
type hostDriver struct {
	hostStarter
	d journal.Driver
}

func (h hostDriver) DriveChildren(ctx context.Context, req journal.SpawnRequest) error {
	return h.p.host("the Starter", func() error { return h.d.DriveChildren(ctx, req) })
}
