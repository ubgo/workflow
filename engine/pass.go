package engine

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// pass is one claimed run on its way through one pass.
type pass struct {
	w     *Worker
	e     *Engine
	c     backend.Claimed
	def   workflow.Definition
	id    workflow.RunID
	then  []journal.Change // what its settle changed of other runs: told after its own end
	after func()           // nil, or what the log says of its settle, once its end was told
	pid   string           // this pass's own id, fresh per claim, on every notice it sends
	sent  time.Time        // when the claim that leased it was sent
	ran   bool             // a body began that no later answer speaks for (Settlement.BodyUnsure)
	went  bool             // a body began (Settlement.Unbegun)
	read  bool             // it is a plain job's and read its key (Settlement.BodyKeyed)
}

// runPass runs the pass of one claimed run, and frees its slot.
func (w *Worker) runPass(ctx context.Context, c backend.Claimed, sent time.Time) {
	defer w.passEnded()
	p := &pass{w: w, e: w.e, c: c, id: c.Row.ID, pid: journal.NewPassID(), sent: sent}
	// a panic that escapes the pass (a Backend method, a host hook the
	// contract does not catch): give the run back, log it, live on
	defer w.e.recovered("pass", func() { p.giveBack(ctx, w.e.opt.giveBack, nil) })
	def, ok := w.bodies.exact(c.Row.Flow, c.Body)
	if !ok { // the claim named a body this worker did not declare: give it back
		p.giveBack(ctx, 0, nil)
		return
	}
	// the stop came while the claim was in flight: nothing starts here any more
	if ctx.Err() != nil {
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
	// the claim's answer came too late: another worker may have the run by now
	if k.late() {
		p.changed(p.lateBack(ctx))
		return
	}
	if res, over := p.overdue(k.ctx); over { // before admission: a full key never holds back the timeout
		p.changed(p.settle(ctx, k, res))
		return
	}
	if !p.admit(k) {
		return
	}
	if k.late() { // the admission took too long; nobody was told of this pass yet
		p.changed(p.lateBack(ctx))
		return
	}
	// the one notice that ends the pass, sent once whatever way it ends; a
	// panic below gives the run back (runPass), and so does an Observer that
	// panics on the running notice, which some observers may have seen
	end := journal.Observed{Left: journal.PassGaveBack}
	defer func() { p.emit(end); p.others() }()
	if !p.holding(ctx, func() { p.notify(journal.Observed{Status: journal.RunRunning}) }) {
		if c, ok := journal.ChangeOf(p.then, p.id); ok && c.Status == journal.RunCancelled {
			end = p.settled(c) // asked to cancel meanwhile: the give-back ended it, as in settle
		}
		return
	}
	p.ran, p.went = true, true // until the pass says otherwise
	res := p.once(k)
	p.ran, p.went, p.read = res.BodyUnsure, res.Began, res.BodyKeyed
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
	p.others()
}

// others tells the observers of the other runs the pass's settle changed, and
// then the log what the settle left to say (after).
func (p *pass) others() {
	p.e.noticeChanges(p.then, p.id)
	p.then = nil
	if p.after != nil {
		p.after()
		p.after = nil
	}
}

// gaveBack tells what a write that gave the run back changed. The run itself
// being due again is no news: the pass's end says so, or no pass had started.
// That it ended cancelled instead is.
func (p *pass) gaveBack(cs []journal.Change) {
	own := p.id
	if c, ok := journal.ChangeOf(cs, p.id); ok && c.Status == journal.RunCancelled {
		own = ""
	}
	p.e.noticeChanges(cs, own)
}

// deadline is when the run's whole-run timeout ends it, false when it has none.
func (p *pass) deadline() (time.Time, bool) {
	limit := hostkit.SettingsOf(p.def).Timeout
	return p.c.Begun.TimeoutFrom.Add(limit), limit > 0
}

// timedOut is the end of a pass whose run is past its deadline.
func (p *pass) timedOut() journal.PassResult {
	return journal.PassResult{End: journal.PassCancelled, Err: hostkit.RunTimeout, Saved: p.e.saved(hostkit.RunTimeout)}
}

// overdue is the end of a run whose whole-run timeout has passed, checked
// before admission and again before the pass, and a pass that cannot read
// the clock.
func (p *pass) overdue(ctx context.Context) (journal.PassResult, bool) {
	end, limited := p.deadline()
	if !limited {
		return journal.PassResult{}, false
	}
	now, err := p.e.now(ctx)
	if err != nil {
		return journal.PassResult{End: journal.PassLost, Err: err}, true
	}
	if end.After(now) {
		return journal.PassResult{}, false
	}
	return p.timedOut(), true
}

// once runs one pass under the run's whole-run timeout.
func (p *pass) once(k *keeper) journal.PassResult {
	ctx := k.ctx
	now, err := p.e.now(ctx)
	if err != nil {
		return journal.PassResult{End: journal.PassLost, Err: err}
	}
	if end, limited := p.deadline(); limited {
		left := end.Sub(now)
		if left <= 0 {
			return p.timedOut()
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
	return p.def.Pass(ctx, p.request(k, now))
}

// request is what the pass is told.
func (p *pass) request(k *keeper, now time.Time) journal.PassRequest {
	o := p.e.opt
	begun := p.c.Begun
	// a fact of the row, which no backend repeats in Begun; UTC on every backend,
	// so the same tick is the same day and the same input
	begun.Tick = p.c.Row.Tick.UTC()
	return journal.PassRequest{
		Run:             p.id,
		Pass:            p.pid,
		Lease:           p.c.Lease,
		Journal:         leasedJournal{bounding{p.e}, k},
		Begun:           begun,
		Now:             now,
		Clock:           p.e.now,
		Grace:           o.grace,
		Codes:           codesOf(o.codes),
		Codec:           o.codec,
		Starter:         &starter{e: p.e, parent: p.c.Row},
		DryRun:          p.c.Begun.Dry,
		CheckGoroutines: o.checkGoroutines || inTest(),
		MaxReclaims:     o.maxReclaims,
		Limits:          o.history,
		Observe:         p.e.observer(),
		Hooks:           p.e.hooksOf(),
	}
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
	p.e.wake.Notify()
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

// sendSettle is one Settle under the pass's lease.
func (p *pass) sendSettle(ctx context.Context, set journal.Settlement) ([]journal.Change, error) {
	return call(ctx, p.e, "Settle", func(ctx context.Context) ([]journal.Change, error) { return p.e.be.Settle(ctx, p.c.Lease, set) })
}

// settleAgain is the wait before a failed settle's second try; each one doubles.
const settleAgain = 100 * time.Millisecond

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
		p.e.wake.Notify()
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

// emit tells the observers about the run. A panic in an observer is logged
// and goes no further: the worker lives on.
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
	o.Run, o.Pass, o.Flow, o.Version, o.Attempt = p.id, p.pid, p.c.Row.Flow, p.c.Body, p.c.Begun.Attempt
	if o.Instance == "" { // a continue's end names the new generation
		o.Instance, o.Generation = p.c.Begun.Instance, p.c.Begun.Generation
	}
	return o
}

// inTest reports whether this program is a test binary: there the goroutine
// check runs on every pass.
func inTest() bool { return flag.Lookup("test.v") != nil }
