package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// SetLimit sets a limit key's cap: Max(n) admits n runs at once, Max(0)
// none, NoLimit every run. It is data: every worker reads it at admission.
func (e *Engine) SetLimit(ctx context.Context, key string, l Limit) error {
	lim, ok := e.be.(Limiter)
	if !ok || !e.Has(CapLimits) {
		return unsupported(CapLimits)
	}
	if !l.Valid() {
		return fmt.Errorf("%w: limit %q: Max of a negative number", workflow.ErrMisuse, key)
	}
	if err := lim.SetLimit(ctx, key, l); err != nil {
		return err
	}
	e.wake.Notify()
	return nil
}

// admitStart checks a start's limits: the backend needs the ability, and a
// key with SkipWhenFull whose queued and running holders fill it skips the
// start (ErrSkipped).
func (e *Engine) admitStart(ctx context.Context, nr *NewRun, keys []journal.LimitKey) error {
	if len(keys) == 0 {
		return nil
	}
	lim, ok := e.be.(Limiter)
	if !ok || !e.Has(CapLimits) {
		return unsupported(CapLimits)
	}
	nr.Limits = keys
	for _, k := range keys {
		if !k.SkipWhenFull {
			continue
		}
		n, cp, err := lim.Holding(ctx, k.Key)
		if err != nil {
			return err
		}
		if !cp.Valid() { // no cap stored yet: the LimitBy maximum
			cp = Max(k.Max)
		}
		if c, capped := cp.N(); capped && n >= c {
			return fmt.Errorf("%w: %s holds %d of %d", workflow.ErrSkipped, k.Key, n, c)
		}
	}
	return nil
}

// startKeys are the limit keys of a start: the request's, else a body's
// here.
func (e *Engine) startKeys(req workflow.StartRequest) ([]journal.LimitKey, error) {
	if req.Limits != nil {
		return req.Limits, nil
	}
	if d, ok := e.bodyOrAny(req.Flow, req.Version); ok {
		return d.LimitKeys(req.Input)
	}
	return nil, nil
}

// admit wins the run's limit slots under its lease, before its pass. On a
// backend with the limits ability every run is admitted through Admit, one
// that names no key too, so a run whose body now names fewer keys gives
// back the others. A run that does not get a slot is given back with no try
// counted; the backend's claim passes over it until the full key has room
// or its RecheckAt passes.
func (p *pass) admit(k *keeper) bool {
	keys, err := p.limitKeys(k.ctx)
	if err != nil {
		p.refuse(k, err)
		return false
	}
	lim, ok := p.e.be.(Limiter)
	if !ok || !p.e.Has(CapLimits) {
		if len(keys) == 0 && p.c.Row.Tick.IsZero() {
			return true
		}
		p.e.logf(slog.LevelError, "a run with limits on a backend without the limits ability", "run", p.id)
		p.giveBack(k.ctx, p.e.opt.giveBack, nil)
		return false
	}
	a := Admission{Run: p.id, Lease: p.c.Lease, Keys: keys, Max: p.w.caps(k.ctx, keys)}
	if a.Outside, err = p.w.outside(k.ctx, keys); err != nil {
		p.e.logf(slog.LevelWarn, "HeldOutside failed: nothing admitted under the key", "run", p.id, "err", err)
		p.giveBack(k.ctx, p.e.opt.giveBack, nil)
		return false
	}
	if a.RecheckAt, err = p.recheckAt(k.ctx, keys, a.Outside); err != nil {
		p.e.logf(slog.LevelWarn, "admission: no clock", "run", p.id, "err", err)
		p.giveBack(k.ctx, p.e.opt.giveBack, nil)
		return false
	}
	var admitted bool
	err = p.e.backend(k.ctx, "Admit", func(ctx context.Context) (err error) { admitted, err = lim.Admit(ctx, a); return err })
	switch {
	case errors.Is(err, journal.ErrLeaseLost):
		return false
	case err != nil: // a store error that may last: due again after the delay
		p.e.logf(slog.LevelWarn, "admission failed", "run", p.id, "err", err)
		p.giveBack(k.ctx, p.e.opt.giveBack, nil)
		return false
	case !admitted: // Admit gave the run back itself, in its one write
		return false
	}
	return true
}

// recheckAt is when the claim looks again at a run refused for a full key
// though no slot is given back: the give-back delay from now, by the
// backend's clock, when a MaxOf answer or a HeldOutside count, which the
// backend's own count never sees, may change; and no later than the end of
// the run's whole-run timeout. Zero when neither applies.
func (p *pass) recheckAt(ctx context.Context, keys []journal.LimitKey, outside map[string]int) (time.Time, error) {
	var at time.Time
	if p.w.asksMaxOf(keys) || heldOutside(outside) {
		now, err := p.e.now(ctx)
		if err != nil {
			return time.Time{}, err
		}
		at = now.Add(p.e.opt.giveBack)
	}
	if limit := hostkit.SettingsOf(p.def).Timeout; limit > 0 {
		if end := p.c.Begun.TimeoutFrom.Add(limit); at.IsZero() || end.Before(at) {
			at = end
		}
	}
	return at, nil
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
	return p.def.LimitKeys(plain)
}

// refuse ends a pass that could not compute the run's limits, as the body's
// own decode would end it (4.9): a pass stopped while the codec ran settles
// nothing and gives the run back due now; an input this host cannot read
// now is given back for another host; an input that does not open or
// decode under the body of the pin is a mismatch of code and history and
// settles the run changed; a key the flow may not use fails the run.
func (p *pass) refuse(k *keeper, err error) {
	var missing *journal.MissingKeyError
	switch {
	case k.ctx.Err() != nil:
		p.giveBack(k.ctx, 0, nil)
	case errors.As(err, &missing):
		p.giveBack(k.ctx, p.e.opt.giveBack, []string{missing.Need})
	case hostkit.GaveBack(err):
		p.giveBack(k.ctx, p.e.opt.giveBack, nil)
	case errors.As(err, new(unopened)), errors.Is(err, workflow.ErrDecode):
		err = fmt.Errorf("%w: %w", workflow.ErrChanged, err)
		p.changed(p.settle(k.ctx, k, journal.PassResult{End: journal.PassChanged, Err: err, Saved: hostkit.Save(p.e.opt.codes, err)}))
	default:
		p.changed(p.settle(k.ctx, k, journal.PassResult{End: journal.PassFailed, Err: err, Saved: hostkit.Save(p.e.opt.codes, err)}))
	}
}

// unopened is saved input bytes the codec did not open.
type unopened struct{ error }

func (u unopened) Unwrap() error { return u.error }

// caps asks MaxOf for each key with its prefix. An error or an invalid
// Limit leaves the key out, so its stored cap stays.
func (w *Worker) caps(ctx context.Context, keys []journal.LimitKey) map[string]Limit {
	out := map[string]Limit{}
	for _, k := range keys {
		for _, m := range w.opt.maxOf {
			if !strings.HasPrefix(k.Key, m.prefix) {
				continue
			}
			l, err := m.fn(ctx, k.Key)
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
	out := map[string]int{}
	for _, k := range keys {
		n, err := w.opt.outside(ctx, k.Key)
		if err != nil {
			return nil, fmt.Errorf("HeldOutside(%s): %w", k.Key, err)
		}
		out[k.Key] = n
	}
	return out, nil
}
