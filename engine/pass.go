package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// pass is one claimed run on its way through one pass.
type pass struct {
	w    *Worker
	e    *Engine
	c    Claimed
	def  workflow.Definition
	id   workflow.RunID
	pid  string    // this pass's own id, fresh per claim, on every notice it sends
	sent time.Time // when the claim that leased it was sent
}

// runPass runs the pass of one claimed run, and frees its slot.
func (w *Worker) runPass(ctx context.Context, c Claimed, sent time.Time) {
	defer w.passEnded()
	p := &pass{w: w, e: w.e, c: c, id: c.Row.ID, pid: journal.NewPassID(), sent: sent}
	// a panic that escapes the pass (a Backend method, a host hook the
	// contract does not catch): give the run back, log it, live on
	defer w.e.recovered("pass", func() { p.giveBack(ctx, w.e.opt.giveBack, nil) })
	def, ok := w.definition(c.Row.Flow, c.Body)
	if !ok { // the claim named a body this worker did not declare: give it back
		p.giveBack(ctx, 0, nil)
		return
	}
	p.def = def
	p.run(ctx)
}

// run admits the run under its limits, keeps its lease, runs the pass and
// settles it.
func (p *pass) run(ctx context.Context) {
	k := p.e.keep(ctx, p.id, p.c.Lease, p.sent)
	defer k.stop()
	if res, over := p.overdue(k.ctx); over { // before admission: a full key never holds back the timeout
		p.changed(p.settle(ctx, k, res))
		return
	}
	if !p.admit(k) {
		return
	}
	// the one notice that ends the pass, sent once whatever way it ends; a
	// panic below gives the run back (runPass), and so does an Observer that
	// panics on the running notice, which some observers may have seen
	end := journal.Observed{Left: journal.PassGaveBack}
	defer func() { p.emit(end) }()
	if !p.holding(ctx, func() { p.notify(journal.Observed{Status: journal.RunRunning}) }) {
		return
	}
	res := p.once(k.ctx)
	end = p.settle(ctx, k, res)
}

// changed tells the observers of a status settled before any pass started (a
// timeout found first, a refused admission): a status change, not a pass end.
func (p *pass) changed(o journal.Observed) {
	if o.Left == journal.PassSettled {
		o = p.fill(o)
		o.Left, o.Pass = "", "" // no pass ran: the notice is from none
		p.e.notice(o)
	}
}

// overdue is the end of a run whose whole-run timeout has passed, checked
// before admission and again before the pass, and a pass that cannot read
// the clock.
func (p *pass) overdue(ctx context.Context) (journal.PassResult, bool) {
	limit := hostkit.SettingsOf(p.def).Timeout
	if limit <= 0 {
		return journal.PassResult{}, false
	}
	now, err := p.e.now(ctx)
	if err != nil {
		return journal.PassResult{End: journal.PassLost, Err: err}, true
	}
	if p.c.Begun.TimeoutFrom.Add(limit).After(now) {
		return journal.PassResult{}, false
	}
	return journal.PassResult{End: journal.PassCancelled, Err: hostkit.RunTimeout, Saved: hostkit.Save(p.e.opt.codes, hostkit.RunTimeout)}, true
}

// once runs one pass under the run's whole-run timeout.
func (p *pass) once(ctx context.Context) journal.PassResult {
	now, err := p.e.now(ctx)
	if err != nil {
		return journal.PassResult{End: journal.PassLost, Err: err}
	}
	limit := hostkit.SettingsOf(p.def).Timeout
	if limit > 0 {
		left := p.c.Begun.TimeoutFrom.Add(limit).Sub(now)
		if left <= 0 {
			return journal.PassResult{End: journal.PassCancelled, Err: hostkit.RunTimeout, Saved: hostkit.Save(p.e.opt.codes, hostkit.RunTimeout)}
		}
		var cancel context.CancelCauseFunc
		ctx, cancel = context.WithCancelCause(ctx)
		defer cancel(nil)
		t := p.e.opt.clock.NewTimer(left)
		defer t.Stop()
		go func() {
			select {
			case <-t.C():
				cancel(hostkit.RunTimeout)
			case <-ctx.Done():
			}
		}()
	}
	return p.def.Pass(ctx, p.request(now))
}

// request is what the pass is told.
func (p *pass) request(now time.Time) journal.PassRequest {
	o := p.e.opt
	return journal.PassRequest{Run: p.id, Pass: p.pid, Lease: p.c.Lease, Journal: bounding{p.e}, Begun: p.c.Begun, Now: now, Clock: p.e.now, Grace: o.grace,
		Codes: codesOf(o.codes), Codec: o.codec, Starter: &starter{e: p.e, parent: p.c.Row}, DryRun: p.c.Begun.Dry,
		CheckGoroutines: o.checkGoroutines || inTest(), MaxReclaims: o.maxReclaims, Limits: o.history, Observe: p.e.observer(),
		Hooks: p.e.hooksOf()}
}

// codesOf keeps a nil table a nil interface.
func codesOf(t *workflow.ErrorCodes) journal.Codes {
	if t == nil {
		return nil
	}
	return t
}

// settle writes how the pass ended and returns the notice that says so. A
// pass whose lease was lost settles nothing: the run comes back when its
// lease ends.
func (p *pass) settle(ctx context.Context, k *keeper, res journal.PassResult) journal.Observed {
	if k.lost() {
		return journal.Observed{Left: journal.PassLeaseLost}
	}
	stopped := ctx.Err() != nil // the host stops the pass: given back due now
	ctx = context.WithoutCancel(ctx)
	now, err := p.e.now(ctx)
	if err != nil {
		p.e.logf(slog.LevelWarn, "settle: no clock", "run", p.id, "err", err)
		return journal.Observed{Left: journal.PassSettleFailed}
	}
	set := res.Settlement(p.id, now)
	if set.Abandon && !stopped && set.DueAt.Before(now.Add(p.e.opt.giveBack)) {
		// a codec that lacks a key, or a store error that may last: try again
		// after the give-back delay, never at every poll
		set.DueAt = now.Add(p.e.opt.giveBack)
	}
	p.timeoutDue(&set)
	k.stop()
	if err := p.e.backend(ctx, "Settle", func(ctx context.Context) error { return p.e.be.Settle(ctx, p.c.Lease, set) }); err != nil {
		if errors.Is(err, journal.ErrLeaseLost) {
			return journal.Observed{Left: journal.PassLeaseLost}
		}
		p.e.logf(slog.LevelWarn, "settle failed", "run", p.id, "err", err)
		return journal.Observed{Left: journal.PassSettleFailed}
	}
	p.e.wake.Notify()
	switch {
	case set.Abandon && stopped:
		return journal.Observed{Left: journal.PassStopped}
	case set.Abandon:
		return journal.Observed{Left: journal.PassGaveBack}
	}
	// the saved form, never res.Err: under a sealing codec the save leaves
	// out a decoder's text, which may quote the payload
	shown := hostkit.Shown(p.e.opt.codes, set.Status, res.Saved)
	call, code := hostkit.Failure(p.e.opt.codes, shown)
	return journal.Observed{Left: journal.PassSettled, Status: set.Status, Err: shown, Call: call, Code: code}
}

// timeoutDue makes a parked run due at its whole-run timeout, so a claim
// finds it then and ends it cancelled.
func (p *pass) timeoutDue(set *journal.Settlement) {
	limit := hostkit.SettingsOf(p.def).Timeout
	if limit <= 0 || set.Abandon || (set.Status != journal.RunWaiting && set.Status != journal.RunQueued) || set.Continue != nil {
		return
	}
	end := p.c.Begun.TimeoutFrom.Add(limit)
	if set.DueAt.IsZero() || end.Before(set.DueAt) {
		set.DueAt = end
	}
}

// giveBack hands the run back unsettled, due after d.
func (p *pass) giveBack(ctx context.Context, d time.Duration, needs []string) {
	ctx = context.WithoutCancel(ctx)
	now, err := p.e.now(ctx)
	if err != nil {
		return
	}
	set := journal.Settlement{Run: p.id, Abandon: true, Now: now, NeedsKey: needs}
	if d > 0 {
		set.DueAt = now.Add(d)
	}
	if err := p.e.backend(ctx, "Settle", func(ctx context.Context) error { return p.e.be.Settle(ctx, p.c.Lease, set) }); err != nil && !errors.Is(err, journal.ErrLeaseLost) {
		p.e.logf(slog.LevelWarn, "give back failed", "run", p.id, "err", err)
	}
}

// holding runs fn while the run is leased and before the pass. When fn
// panics (a host's Observer), the run is given back first, after the
// give-back delay so a broken observer does not run it in circles, and the
// panic is logged: the worker lives on.
func (p *pass) holding(ctx context.Context, fn func()) (ok bool) {
	defer func() {
		if ok {
			return
		}
		r := recover()
		p.giveBack(ctx, p.e.opt.giveBack, nil)
		p.e.logf(slog.LevelError, "an observer panicked before the pass; the run was given back", "run", p.id, "panic", r)
	}()
	fn()
	return true
}

// emit tells the observers about the run. A panic in an observer is logged
// and goes no further: the worker lives on (6.4).
func (p *pass) emit(o journal.Observed) {
	p.e.notice(p.fill(o))
}

// notify tells the observers about the run and lets a panic through, for
// holding to give the run back.
func (p *pass) notify(o journal.Observed) {
	if f := p.e.observer(); f != nil {
		p.call(f, o)
	}
}

func (p *pass) call(f func(journal.Observed), o journal.Observed) {
	f(p.fill(o))
}

// fill names the run, the attempt and this pass on a notice of the pass.
func (p *pass) fill(o journal.Observed) journal.Observed {
	o.Run, o.Pass, o.Flow, o.Version, o.Instance = p.id, p.pid, p.c.Row.Flow, p.c.Body, p.c.Begun.Instance
	o.Generation, o.Attempt = p.c.Begun.Generation, p.c.Begun.Attempt
	return o
}
