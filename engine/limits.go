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
	"github.com/ubgo/workflow/engine/limits"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// SetLimit sets a limit key's cap: backend.MaxRuns(n) admits n runs at once,
// MaxRuns(0) none, backend.NoLimit every run. It is data: every worker reads it at
// admission.
func (e *Engine) SetLimit(ctx context.Context, key string, l backend.Limit) error {
	lim, ok := e.be.(backend.Limiter)
	if !ok || !e.Has(backend.CapLimits) {
		return backend.Unsupported(backend.CapLimits)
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

// limitStart puts a start's limit keys on it. The backend's Create judges
// the SkipWhenFull ones in its own write, after the start's key: a key that
// names a run finds that run, however full its limit is (design 6.8).
func (e *Engine) limitStart(nr *backend.NewRun, keys []journal.LimitKey) error {
	if len(keys) == 0 {
		return nil
	}
	if _, ok := e.be.(backend.Limiter); !ok || !e.Has(backend.CapLimits) {
		return backend.Unsupported(backend.CapLimits)
	}
	nr.Limits = keys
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
// back the others. Only a run that never named one (Claimed.NoLimits) is not,
// and only before its first renewal is due: after a slower claim the admission
// is the first to hear that the run was taken away. A run that does not get a
// slot is given back with no try counted; the backend's claim passes over it
// until the full key has room or its RecheckAt passes.
func (p *pass) admit(k *keeper) bool {
	keys, err := p.limitKeys(k.ctx)
	if err != nil {
		p.refuse(k, err)
		return false
	}
	lim, ok := p.e.be.(backend.Limiter)
	if !ok || !p.e.Has(backend.CapLimits) {
		if len(keys) == 0 && p.c.Row.Tick.IsZero() {
			return true
		}
		p.e.logf(slog.LevelError, "a run with limits on a backend without the limits ability", "run", p.id)
		p.giveBack(k.ctx, p.e.opt.giveBack, nil)
		return false
	}
	if len(keys) == 0 && p.c.NoLimits && p.e.opt.clock.Now().Before(p.sent.Add(p.e.opt.lease/3)) {
		return true // no slot to win, and no renewal due that could tell more
	}
	a := backend.Admission{Run: p.id, Lease: p.c.Lease, Keys: keys, Max: p.w.caps(k.ctx, keys)}
	if a.Outside, err = p.w.outside(k.ctx, keys); err != nil {
		p.notAdmitted(k, "HeldOutside failed: nothing admitted under the key", err)
		return false
	}
	if a.RecheckAt, err = p.recheckAt(k.ctx, keys, a.Outside); err != nil {
		p.notAdmitted(k, "admission: no clock", err)
		return false
	}
	var admitted bool
	var cs []journal.Change
	err = p.e.backend(k.ctx, "Admit", func(ctx context.Context) (err error) { admitted, cs, err = lim.Admit(ctx, a); return err })
	switch {
	case errors.Is(err, journal.ErrLeaseLost):
		return false
	case err != nil:
		p.notAdmitted(k, "admission failed", err)
		return false
	case !admitted: // Admit gave the run back itself, in its one write
		p.gaveBack(cs)
		return false
	}
	return true
}

// notAdmitted gives back a run whose admission failed: due now when the host
// stops the pass, else after the give-back delay, since the error may last.
func (p *pass) notAdmitted(k *keeper, what string, err error) {
	if k.ctx.Err() != nil {
		p.giveBack(k.ctx, 0, nil)
		return
	}
	p.e.logf(slog.LevelWarn, what, "run", p.id, "err", err)
	p.giveBack(k.ctx, p.e.opt.giveBack, nil)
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
		p.changed(p.settle(k.ctx, k, journal.PassResult{End: journal.PassChanged, Err: err, Saved: p.e.saved(err)}))
	default:
		p.changed(p.settle(k.ctx, k, journal.PassResult{End: journal.PassFailed, Err: err, Saved: p.e.saved(err)}))
	}
}

// unopened is saved input bytes the codec did not open.
type unopened struct{ error }

func (u unopened) Unwrap() error { return u.error }

// caps asks MaxOf for each key with its prefix. An error or an invalid
// Limit leaves the key out, so its stored cap stays.
func (w *Worker) caps(ctx context.Context, keys []journal.LimitKey) map[string]backend.Limit {
	out := map[string]backend.Limit{}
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

// fullKeysARound is how many full keys one round looks at.
const fullKeysARound = 100

// reportLimitWaits warns of runs that wait for a limit whose holder waits for a
// child (design 6.8): the child, or a run beside it, may need a slot the waiting
// run holds, and then all of them wait for ever. A holder is told once a key,
// until it is seen no more. seen is what the last round told, updated in place.
func (w *Worker) reportLimitWaits(ctx context.Context, seen map[string]bool) {
	lim, ok := w.e.be.(backend.Limiter)
	if !ok || !w.e.Has(backend.CapLimits) {
		return
	}
	now := map[string]bool{}
	var rows []backend.RunRow
	err := w.e.backend(ctx, "Waiters", func(ctx context.Context) (err error) { rows, err = lim.Waiters(ctx, "", fullKeysARound); return err })
	for _, row := range rows {
		if err != nil {
			break
		}
		var lw limits.Wait
		err = w.e.backend(ctx, "LimitWait", func(ctx context.Context) (err error) {
			lw, err = limits.WaitOf(ctx, w.e.be, workflow.RunRef{ID: row.ID})
			return err
		})
		if errors.Is(err, workflow.ErrNotFound) { // ended and pruned since it was listed
			err = nil
			continue
		}
		if err != nil {
			break
		}
		for _, h := range lw.Holders {
			if h.Child == "" {
				continue
			}
			id := lw.Key + "\x00" + string(h.Ref.ID)
			if now[id] = true; seen[id] {
				continue
			}
			level, msg := slog.LevelWarn, "a run waits for a limit whose holder waits for a child: if that child needs what the run holds, they wait for ever"
			if lw.Forever() {
				level, msg = slog.LevelError, "a run waits for ever: its own parent holds the limit it needs and waits for it; give that limit ReleaseWhileWaiting"
			}
			w.e.logf(level, msg, "limit", lw.Key, "run", row.ID, "flow", row.Flow, "holder", h.Ref.ID, "holder_flow", h.Ref.Flow, "child", h.Child)
		}
	}
	if err != nil {
		if ctx.Err() == nil {
			w.e.logf(slog.LevelWarn, "the check of full limits failed", "err", err)
		}
		return
	}
	clear(seen)
	for id := range now {
		seen[id] = true
	}
}
