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

// settle writes how the pass ended and returns the notice that says so. A
// pass whose lease was lost settles nothing: the run comes back when its
// lease ends, or now when the pass never began a body.
func (p *pass) settle(ctx context.Context, k *keeper, res journal.PassResult) journal.Observed {
	if k.lost() {
		if !p.went {
			return p.lateBack(ctx)
		}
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
	if set.Abandon && !stopped && res.Err != nil {
		p.e.logf(slog.LevelWarn, "the pass gave the run back", "run", p.id, "flow", p.c.Row.Flow, "due", set.DueAt, "err", p.e.saved(res.Err).Msg)
	}
	p.timeoutDue(&set)
	k.stop()
	cs, err := p.write(ctx, set, func() bool { return !stopped && !k.past() })
	if err != nil {
		if errors.Is(err, journal.ErrLeaseLost) {
			return journal.Observed{Left: journal.PassLeaseLost}
		}
		p.e.logf(slog.LevelWarn, "settle failed", "run", p.id, "err", err)
		p.after = func() { p.e.tooManyLeft(ctx, p.id, set, err) }
		return journal.Observed{Left: journal.PassSettleFailed}
	}
	p.e.wake.notify()
	p.then = cs
	wrote, ok := journal.ChangeOf(cs, p.id)
	switch {
	case set.Abandon && ok && wrote.Status == journal.RunCancelled: // asked to cancel meanwhile: the give-back ended it
	case set.Abandon && stopped:
		return journal.Observed{Left: journal.PassStopped}
	case set.Abandon:
		return journal.Observed{Left: journal.PassGaveBack}
	case !ok: // a backend that answers nothing: what the pass asked for
		wrote = journal.Change{Run: p.id, Status: set.Status, Err: res.Saved}
	}
	return p.settled(wrote)
}

// timeoutDue makes a parked run due at its whole-run timeout, so a claim
// finds it then and ends it cancelled.
func (p *pass) timeoutDue(set *journal.Settlement) {
	end, limited := p.deadline()
	if !limited || set.Abandon || (set.Status != journal.RunWaiting && set.Status != journal.RunQueued) || set.Continue != nil {
		return
	}
	if set.DueAt.IsZero() || end.Before(set.DueAt) {
		set.DueAt = end
	}
}

// write sends the settlement, and again while a try fails and held says that the
// lease still has time: the body is over, and a run whose end is not saved runs
// again, a plain job from its start. A try that was saved and whose answer was
// lost moved the token, so the next one is refused as a lost lease.
func (p *pass) write(ctx context.Context, set journal.Settlement, held func() bool) (cs []journal.Change, err error) {
	for wait := settleAgain; ; wait *= 2 {
		cs, err = p.sendSettle(ctx, set)
		if err == nil || errors.Is(err, journal.ErrLeaseLost) || errors.Is(err, workflow.ErrMisuse) || errors.Is(err, workflow.ErrNotFound) || !held() {
			return cs, err
		}
		p.e.logf(slog.LevelWarn, "settle failed; it is tried again while the lease holds", "run", p.id, "err", err)
		<-p.e.opt.clock.NewTimer(min(wait, p.e.opt.lease/12)).C()
		if !held() {
			return nil, err
		}
	}
}

// settleAgain is the wait before a failed settle's second try; each one doubles.
const settleAgain = 100 * time.Millisecond

// sendSettle is one Settle under the pass's lease.
func (p *pass) sendSettle(ctx context.Context, set journal.Settlement) ([]journal.Change, error) {
	return call(ctx, p.e, "Settle", func(ctx context.Context) ([]journal.Change, error) { return p.e.be.Settle(ctx, p.c.Lease, set) })
}

// settled is the notice that ends a pass whose settle wrote c: the status the
// store wrote, which a cancel request, a signal or a changed child may have
// made another than the pass asked for. A continue sends its own notice
// first, and the end then names the new generation.
func (p *pass) settled(c journal.Change) journal.Observed {
	end := journal.Observed{Left: journal.PassSettled, Status: c.Status}
	if c.Next != "" {
		p.emit(journal.Observed{Status: journal.RunContinued, Next: c.Next})
		end.Instance, end.Generation = c.Next, c.Generation+1
	}
	// the saved form, never res.Err: under a sealing codec the save leaves
	// out a decoder's text, which may quote the payload
	end.Err = hostkit.Shown(p.e.opt.codes, c.Status, c.Err)
	end.Call, end.Code = hostkit.Failure(p.e.opt.codes, end.Err)
	return end
}

// giveBack hands the run back unsettled, due after d.
func (p *pass) giveBack(ctx context.Context, d time.Duration, needs []string) {
	cs, _ := p.handBack(ctx, d, needs)
	p.gaveBack(cs)
}

// lateBack gives back, due now, a run whose lease ran out before its body
// began. Left alone it would count as a job whose worker died (MaxReclaims),
// though nothing ran. When another worker has the run by now, the give-back is
// refused by its token and changes nothing.
func (p *pass) lateBack(ctx context.Context) journal.Observed {
	p.e.logf(slog.LevelWarn, "the lease ran out before the body began: the run goes back", "run", p.id, "flow", p.c.Row.Flow)
	cs, err := p.handBack(ctx, 0, nil)
	if err == nil {
		p.e.wake.notify()
	}
	p.then = cs
	c, ok := journal.ChangeOf(cs, p.id)
	switch {
	case errors.Is(err, journal.ErrLeaseLost):
		return journal.Observed{Left: journal.PassLeaseLost}
	case err != nil: // logged
		return journal.Observed{Left: journal.PassSettleFailed}
	case ok && c.Status == journal.RunCancelled: // asked to cancel meanwhile: the give-back ended it
		return p.settled(c)
	case ctx.Err() != nil:
		return journal.Observed{Left: journal.PassStopped}
	}
	return journal.Observed{Left: journal.PassGaveBack}
}

// handBack is giveBack's write: it answers what it changed and tells nobody.
// A failure is logged here, but for a lease that is another's by now.
func (p *pass) handBack(ctx context.Context, d time.Duration, needs []string) ([]journal.Change, error) {
	ctx = context.WithoutCancel(ctx)
	now, err := p.e.now(ctx)
	if err != nil {
		p.e.logf(slog.LevelWarn, "give back failed: no clock", "run", p.id, "err", err)
		return nil, err
	}
	set := journal.Settlement{Run: p.id, Abandon: true, Now: now, NeedsKey: needs, BodyUnsure: p.ran, BodyKeyed: p.read, Unbegun: !p.went}
	if d > 0 {
		set.DueAt = now.Add(d)
	}
	cs, err := p.sendSettle(ctx, set)
	if err == nil {
		return cs, nil
	}
	if !errors.Is(err, journal.ErrLeaseLost) {
		p.e.logf(slog.LevelWarn, "give back failed", "run", p.id, "err", err)
	}
	return nil, err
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
		p.then, _ = p.handBack(ctx, p.e.opt.giveBack, nil) // told after the pass's end
		p.e.logf(slog.LevelError, "an observer panicked before the pass; the run was given back", "run", p.id, "panic", r)
	}()
	fn()
	return true
}
