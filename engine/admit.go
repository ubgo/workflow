package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// SetLimit stores how many runs may hold a limit key at once:
// backend.MaxRuns(n), MaxRuns(0) for none, or backend.NoLimit. It holds for
// every process, from the next run that is let in, and it stays: from now on the
// maximum in LimitBy does not count for this key, only another SetLimit or a
// MaxOf changes it. It returns ErrMisuse for a negative number, for the zero
// Limit, which says nothing, and for a key that no run can have: an empty one, one that
// begins with "~", and one that is not UTF-8 or has a zero byte. It returns
// ErrUnsupported when the backend has no limits (backend.CapLimits). It does not know
// which keys LimitBy gives: a key with a typing error is saved, and limits nothing.
//
// To hold the work of one customer, give the flow a LimitBy with a key for each, and call
// SetLimit(ctx, key, backend.MaxRuns(0)). A run that has its place goes on, with its next
// tries too, unless the limit has workflow.ReleaseWhileWaiting: then each try needs the place
// again and is held. Time limits go on during the hold, as under [Engine.Pause]: a call whose
// RetryPolicy.Until passed since its first try fails when you let go, with no other try. So
// look for the failed runs of that key then, and [Engine.Reset] each from its call, which gives
// it the whole time again. A call with no try yet has lost nothing.
//
// Where a [MaxOf] answers for the key, this holds nobody: its next answer replaces the 0 when
// a run is about to be let in, and the work goes on. Let that MaxOf answer backend.MaxRuns(0)
// for as long as the hold is to last.
//
// To give the key its number back, keep that number yourself, or read it before:
// Backend().(backend.Limiter).Holding(ctx, key) returns what is set now.
func (e *Engine) SetLimit(ctx context.Context, key string, l backend.Limit) error {
	if err := hostkit.HostCall(ctx, "SetLimit"); err != nil {
		return err
	}
	lim, err := backend.As[backend.Limiter](e.be, backend.CapLimits)
	if err != nil {
		return err
	}
	if !l.Valid() {
		return fmt.Errorf("%w: limit %q: this Limit sets no maximum: give MaxRuns with a number of 0 or more, or NoLimit", workflow.ErrMisuse, key)
	}
	if err := hostkit.CheckLimitKey(key); err != nil {
		return err
	}
	if err := lim.SetLimit(ctx, key, l); err != nil {
		return err
	}
	e.wake.notify()
	return nil
}

// admit wins the run's limit slots under its lease, before its pass. On a
// backend with the limits ability every run is admitted through Admit, one that
// names no key too, so a run whose body now names fewer keys gives back the
// others. Only a run that never named one (Claimed.NoLimits) is not, and only
// before its first renewal is due: after a slower claim the admission is the
// first to hear that the run was taken away. A run that does not get a slot is
// given back with no try counted; the backend's claim passes over it until the
// full key has room or the time to ask again comes (Admission.AskAgainAt). ok
// is false for a run that is not admitted, and end is then what is to be told
// of it.
func (p *pass) admit(k *keeper) (end passEnd, ok bool) {
	keys, err := p.limitKeys(k.ctx)
	if err != nil {
		return p.refuse(k, err), false
	}
	lim, err := backend.As[backend.Limiter](p.e.be, backend.CapLimits)
	if err != nil {
		if len(keys) == 0 { // nor a slot of SkipIfRunning: createTick refuses such a tick here
			return passEnd{}, true
		}
		p.e.logf(slog.LevelError, "a run with limits on a backend without the limits ability", "run", p.id)
		return p.giveBack(k.ctx, p.e.opt.giveBack, nil), false
	}
	if len(keys) == 0 && p.c.NoLimits && p.e.opt.clock.Now().Before(p.sent.Add(p.e.opt.lease/3)) {
		return passEnd{}, true // no slot to win, and no renewal due that could tell more
	}
	a := backend.Admission{Run: p.id, Lease: p.c.Lease, Pin: p.c.Row.Pin, Keys: keys, Max: p.w.caps(k.ctx, keys),
		Timeout: hostkit.SettingsOf(p.def).Timeout}
	if a.Outside, err = p.w.outside(k.ctx, keys); err != nil {
		return p.notAdmitted(k, "HeldOutside failed: nothing admitted under the key", err), false
	}
	if a.RecheckAt, err = p.recheckAt(k.ctx, keys, a.Outside); err != nil {
		return p.notAdmitted(k, "admission: no clock", err), false
	}
	var admitted bool
	var cs []journal.Change
	err = p.e.backend(k.ctx, "Admit", func(ctx context.Context) (err error) { admitted, cs, err = lim.Admit(ctx, a); return err })
	switch {
	case errors.Is(err, journal.ErrLeaseLost):
		return passEnd{}, false
	case err != nil:
		return p.notAdmitted(k, "admission failed", err), false
	case !admitted: // Admit gave the run back itself, in its one write
		return p.gaveBack(cs), false
	}
	return passEnd{}, true
}

// notAdmitted gives back a run whose admission failed: due now when the host
// stops the pass, else after the give-back delay, since the error may last.
func (p *pass) notAdmitted(k *keeper, what string, err error) passEnd {
	if k.ctx.Err() != nil {
		return p.giveBack(k.ctx, 0, nil)
	}
	p.e.logf(slog.LevelWarn, what, "run", p.id, "err", err)
	return p.giveBack(k.ctx, p.e.opt.giveBack, nil)
}

// recheckAt is when the claim looks again at a run refused for a full key
// though no slot is given back: the give-back delay from now, by the
// backend's clock, when a MaxOf answer or a HeldOutside count, which the
// backend's own count never sees, may change. Else zero.
func (p *pass) recheckAt(ctx context.Context, keys []journal.LimitKey, outside map[string]int) (time.Time, error) {
	if !p.w.asksMaxOf(keys) && !heldOutside(outside) {
		return time.Time{}, nil
	}
	now, err := p.e.now(ctx)
	if err != nil {
		return time.Time{}, err
	}
	return now.Add(p.e.opt.giveBack), nil
}

// heldOutside reports whether HeldOutside counted a holder of a key.
func heldOutside(outside map[string]int) bool {
	for _, n := range outside {
		if n > 0 {
			return true
		}
	}
	return false
}

// limitKeys are the run's keys, from the input its current generation runs
// on, by the body that serves its pin.
func (p *pass) limitKeys(ctx context.Context) ([]journal.LimitKey, error) {
	b := p.c.Begun
	info := journal.CodecInfo{Run: p.id, RunKey: b.Key, Flow: p.c.Row.Flow, Payload: journal.PayloadInput, Labels: b.Labels}
	plain, err := hostkit.Open(ctx, p.e.opt.codec, b.Codec, info, b.Input)
	if err != nil {
		return nil, unopened{err}
	}
	return limitKeysOf(p.def, plain)
}

// limitKeysOf is def's keys of an input. The key functions are the flow's own
// code, so one that panics is an error of the flow, never a give-back: the
// same input would panic at every claim.
func limitKeysOf(def workflow.Definition, plain []byte) (keys []journal.LimitKey, err error) {
	err = guard("LimitBy key", func() (err error) { keys, err = def.LimitKeys(plain); return err })
	return keys, err
}

// refuse ends a pass that could not compute the run's limits, as the body's
// own decode would end it: a pass stopped while the codec ran settles
// nothing and gives the run back due now; an input this host cannot read
// now is given back for another host; an input that does not open or
// decode under the body of the pin is a mismatch of code and history and
// settles the run changed; a key the flow may not use fails the run.
func (p *pass) refuse(k *keeper, err error) passEnd {
	var missing *journal.MissingKeyError
	switch {
	case k.ctx.Err() != nil:
		return p.giveBack(k.ctx, 0, nil)
	case errors.As(err, &missing):
		return p.giveBack(k.ctx, p.e.opt.giveBack, []string{missing.Need})
	case hostkit.GaveBack(err):
		return p.giveBack(k.ctx, p.e.opt.giveBack, nil)
	case errors.As(err, new(unopened)), errors.Is(err, workflow.ErrDecode):
		err = fmt.Errorf("%w: %w", workflow.ErrChanged, err)
		return p.settle(k.ctx, k, journal.PassResult{End: journal.PassChanged, Err: err, Saved: p.e.saved(err)})
	}
	return p.settle(k.ctx, k, journal.PassResult{End: journal.PassFailed, Err: err, Saved: p.e.saved(err)})
}

// unopened is saved input bytes the codec did not open.
type unopened struct{ error }

func (u unopened) Unwrap() error { return u.error }

// caps asks MaxOf for each key with its prefix. An error or an invalid
// Limit leaves the key out, so its stored cap stays.
func (w *Worker) caps(ctx context.Context, keys []journal.LimitKey) map[string]backend.Limit {
	ctx, cancel := w.e.bounded(ctx) // for all keys together
	defer cancel()
	out := map[string]backend.Limit{}
	for _, k := range keys {
		for _, m := range w.opt.maxOf {
			if !strings.HasPrefix(k.Key, m.prefix) {
				continue
			}
			var l backend.Limit
			var err error
			apart(func() { l, err = m.fn(ctx, k.Key) })
			if err != nil || !l.Valid() {
				w.e.logf(slog.LevelWarn, "MaxOf gave no cap; the stored cap stays", "key", k.Key, "err", err)
				break
			}
			out[k.Key] = l
			break
		}
	}
	return out
}

// asksMaxOf reports whether a MaxOf answers for one of the keys.
func (w *Worker) asksMaxOf(keys []journal.LimitKey) bool {
	for _, k := range keys {
		for _, m := range w.opt.maxOf {
			if strings.HasPrefix(k.Key, m.prefix) {
				return true
			}
		}
	}
	return false
}

// outside asks HeldOutside for each key.
func (w *Worker) outside(ctx context.Context, keys []journal.LimitKey) (map[string]int, error) {
	if w.opt.outside == nil {
		return nil, nil
	}
	ctx, cancel := w.e.bounded(ctx) // for all keys together
	defer cancel()
	out := map[string]int{}
	for _, k := range keys {
		var n int
		var err error
		apart(func() { n, err = w.opt.outside(ctx, k.Key) })
		if err != nil {
			return nil, fmt.Errorf("HeldOutside(%s): %w", k.Key, err)
		}
		if n < 0 { // such as "in use, less my own", read at two moments: it must not raise the maximum
			w.e.logf(slog.LevelWarn, "HeldOutside answered a number below 0, which counts as 0", "key", k.Key, "answer", n)
			n = 0
		}
		out[k.Key] = n
	}
	return out, nil
}
