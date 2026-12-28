package engine

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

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

// admit wins the run's limit slots under its lease, before its pass. A run
// with no limits is admitted at once. A run that does not get a slot is
// given back with no try counted; the backend's claim passes over it until
// the full key has room.
func (p *pass) admit(k *keeper) bool {
	keys, err := p.limitKeys(k.ctx)
	if err != nil {
		p.refuse(k, err)
		return false
	}
	if len(keys) == 0 && p.c.Row.Tick.IsZero() {
		return true
	}
	lim, ok := p.e.be.(Limiter)
	if !ok {
		if len(keys) == 0 {
			return true
		}
		p.e.logf(slog.LevelError, "a run with limits on a backend without the limits ability", "run", p.id)
		p.giveBack(k.ctx, p.e.opt.giveBack, nil)
		return false
	}
	a := Admission{Run: p.id, Lease: p.c.Lease, Keys: keys, Max: p.w.caps(k.ctx, keys)}
	if p.w.asksMaxOf(keys) { // its answer is read only here: look again after the delay
		a.RecheckAt = p.e.opt.clock.Now().Add(p.e.opt.giveBack)
	}
	if a.Outside, err = p.w.outside(k.ctx, keys); err != nil {
		p.e.logf(slog.LevelWarn, "HeldOutside failed: nothing admitted under the key", "run", p.id, "err", err)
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

// limitKeys are the run's keys, from the input its current generation runs
// on, by the body that serves its pin.
func (p *pass) limitKeys(ctx context.Context) ([]journal.LimitKey, error) {
	b := p.c.Begun
	info := journal.CodecInfo{Run: p.id, RunKey: b.Key, Flow: p.c.Row.Flow, Payload: journal.PayloadInput, Labels: b.Labels}
	plain, err := hostkit.Open(ctx, p.e.opt.codec, b.Codec, info, b.Input)
	if err != nil {
		return nil, err
	}
	return p.def.LimitKeys(plain)
}

// refuse ends a pass that could not compute the run's limits: an input this
// host cannot read is given back for another host; a key the flow may not
// use fails the run.
func (p *pass) refuse(k *keeper, err error) {
	var missing *journal.MissingKeyError
	switch {
	case errors.As(err, &missing):
		p.giveBack(k.ctx, p.e.opt.giveBack, []string{missing.Need})
	case hostkit.GaveBack(err):
		p.giveBack(k.ctx, p.e.opt.giveBack, nil)
	default:
		res := journal.PassResult{End: journal.PassFailed, Err: err, Saved: hostkit.Save(p.e.opt.codes, err)}
		p.settle(k.ctx, k, res)
	}
}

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
