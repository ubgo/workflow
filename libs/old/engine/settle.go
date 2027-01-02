package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// settle writes how the pass ended and answers what is to be told of it. A pass
// whose lease was lost settles nothing: the run comes back when its lease ends,
// or now when the pass never began a body.
func (p *pass) settle(ctx context.Context, k *keeper, res journal.PassResult) passEnd {
	if k.lost() {
		if !p.body.began {
			return p.giveBackLate(ctx)
		}
		if slow := p.slow.Load(); slow != nil && ctx.Err() == nil { // a stopped pass counts nothing
			return p.settleSlow(context.WithoutCancel(ctx), res, slow.err)
		}
		return left(journal.PassLeaseLost)
	}
	stopped := ctx.Err() != nil // the host stops the pass: given back due now
	ctx = context.WithoutCancel(ctx)
	now, err := p.timeOfEnd(ctx, stopped)
	if err != nil {
		p.e.logf(slog.LevelWarn, "settle: no clock", "run", p.id, "err", err)
		return left(journal.PassSettleFailed)
	}
	set := res.Settlement(p.id, now)
	if set.Abandon && !stopped {
		p.countSlow(&set, res.Err)
	}
	if set.DueAt = p.retryAt(set, stopped); set.Abandon && errors.Is(res.Err, journal.ErrWithdrawn) {
		set.DueAt = set.Now // the next pass reads the signals anew, so it cannot meet the same one
	}
	if set.Abandon && !stopped && res.Err != nil {
		p.e.logf(slog.LevelWarn, "the pass gave the run back", "run", p.id, "flow", p.c.Row.Flow, "due", set.DueAt, "err", p.e.shown(res.Err))
	}
	p.timeoutDue(&set)
	k.stop()
	cs, err := p.write(ctx, set, stopped)
	if !stopped && p.countSlow(&set, err) { // the end itself was too big
		set.DueAt = p.retryAt(set, stopped)
		cs, err = p.sendSettle(ctx, set)
	}
	return p.settleEnd(ctx, res, set, cs, err, stopped)
}

// settleEnd is the end of a pass whose settle answered cs and err.
func (p *pass) settleEnd(ctx context.Context, res journal.PassResult, set journal.Settlement, cs []journal.Change, err error, stopped bool) passEnd {
	if errors.Is(err, journal.ErrLeaseLost) {
		return left(journal.PassLeaseLost)
	}
	if err != nil {
		level := slog.LevelWarn
		if isDamaged(err) { // it stays so until a person or a newer release comes
			level = slog.LevelError
		}
		p.e.logf(level, "settle failed", "run", p.id, "err", err)
		end := left(journal.PassSettleFailed)
		end.explains = func() { p.e.tooManyLeft(ctx, p.id, set, err) }
		return end
	}
	p.e.wake.notify()
	return p.outcome(res, set, cs, stopped)
}

// slowWrite is a Put, or a start of children, that was too big for its time.
type slowWrite struct {
	err  error
	call string // the call whose result or children it had, "" for none: a reset starts from it by default
	done bool   // it had the result of a call
}

// actionSaved is the key of the first Run or Do that recs hold a result of, "" for
// none. The store has such a call already, as running.
func actionSaved(recs []journal.Record) string {
	for _, r := range recs {
		if len(r.Output) > 0 && (r.Kind == journal.KindRun || r.Kind == journal.KindDo) {
			return r.Key
		}
	}
	return ""
}

// countSlow reports whether err says that a write was too big for its time, and then
// makes set the small settlement that counts it: the run goes back, or fails when this
// is the last of MaxReclaims such passes. An outage has another error and is not
// counted, and the count is a write itself, so the store must take small ones.
func (p *pass) countSlow(set *journal.Settlement, err error) bool {
	if !errors.Is(err, journal.ErrTooSlow) {
		return false
	}
	n := p.c.Begun.SlowWrites + 1
	small := journal.Settlement{Run: set.Run, Now: set.Now, BodyKeyed: set.BodyKeyed, BodyUnsure: set.BodyUnsure}
	if n < p.e.opt.maxReclaims {
		small.Abandon, small.TooSlow = true, true
	} else {
		small.Status, small.BodyTries, small.BodySnoozes = journal.RunFailed, set.BodyTries, set.BodySnoozes
		if slow := p.slow.Load(); slow != nil {
			small.Anchor = slow.call
		}
		err := fmt.Errorf("engine: %d passes in a row could not save what they had, since it was too big for the time: "+
			"give the engine a longer Lease, or save the value elsewhere and return a reference to it: %w", n, err)
		if slow := p.slow.Load(); len(set.Output) > 0 || slow != nil && slow.done {
			err = fmt.Errorf("%w: %w", workflow.ErrUnsaved, err)
		}
		small.Err = p.e.saved(err)
	}
	*set = small
	p.e.logf(slog.LevelWarn, "a write of the run was too big for its time", "run", p.id, "flow", p.c.Row.Flow,
		"times", n, "fails_at", p.e.opt.maxReclaims, "err", err)
	return true
}

// settleSlow ends a pass that lost its lease during a write too big for its time: the
// renewals may have waited behind it. Its token still writes as long as no other
// worker has the run. It asks for the time once and settles once.
func (p *pass) settleSlow(ctx context.Context, res journal.PassResult, slow error) passEnd {
	now, err := p.timeOfEnd(ctx, true)
	if err != nil {
		p.e.logf(slog.LevelWarn, "settle: no clock", "run", p.id, "err", err)
		return left(journal.PassLeaseLost)
	}
	set := res.Settlement(p.id, now)
	p.countSlow(&set, slow)
	set.DueAt = p.retryAt(set, false)
	cs, err := p.sendSettle(ctx, set)
	return p.settleEnd(ctx, res, set, cs, err, false)
}

// left is the end of a pass that wrote no status and changed no run.
func left(how journal.PassLeft) passEnd { return passEnd{notice: journal.Observed{Left: how}} }

// retryAt is when the settled run is due. One that is given back for a codec that
// lacks a key, or for a store error that may last, is tried again after the
// give-back delay at the earliest, never at every poll.
func (p *pass) retryAt(set journal.Settlement, stopped bool) time.Time {
	if earliest := set.Now.Add(p.e.opt.giveBack); set.Abandon && !stopped && set.DueAt.Before(earliest) {
		return earliest
	}
	return set.DueAt
}

// outcome is the end of a pass whose settle was written and changed cs.
func (p *pass) outcome(res journal.PassResult, set journal.Settlement, cs []journal.Change, stopped bool) passEnd {
	wrote, ok := journal.ChangeOf(cs, p.id)
	switch {
	case set.Abandon && ok && wrote.Status == journal.RunCancelled: // asked to cancel meanwhile: the give-back ended it
	case set.Abandon && stopped:
		return passEnd{notice: journal.Observed{Left: journal.PassStopped}, changes: cs}
	case set.Abandon:
		return passEnd{notice: journal.Observed{Left: journal.PassGaveBack}, changes: cs}
	case !ok: // a backend that answers nothing: what the pass asked for
		wrote = journal.Change{Run: p.id, Status: set.Status, Err: cmp.Or(set.Err, res.Saved)}
	}
	return p.settled(wrote, cs)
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

// write sends the settlement, and again while a try fails and the lease has time:
// the body is over, and a run whose end is not saved runs again, a plain job from
// its start. A try that was saved and whose answer was lost moved the token, so the
// next one is refused as a lost lease.
func (p *pass) write(ctx context.Context, set journal.Settlement, stopped bool) (cs []journal.Change, err error) {
	err = p.whileHeld(stopped, "settle failed; it is tried again while the lease holds", func() (err error) {
		cs, err = p.sendSettle(ctx, set)
		return err
	})
	return cs, err
}

// timeOfEnd is the backend's clock for the write that ends the pass. It is asked
// again as that write is sent again, since without it nothing is written.
func (p *pass) timeOfEnd(ctx context.Context, stopped bool) (now time.Time, err error) {
	err = p.whileHeld(stopped, "no clock at the end of a pass; it is asked again while the lease holds", func() (err error) {
		now, err = p.e.now(ctx)
		return err
	})
	return now, err
}

// isDamaged reports whether err is of a saved row that cannot be read, such as that of
// the parent whose child ends.
func isDamaged(err error) bool { return errors.As(err, new(*backend.DamagedError)) }

// settleAgain is the wait before the second try of whileHeld; each one doubles.
const settleAgain = 100 * time.Millisecond

// whileHeld calls try, and again while it fails and the lease still has time; again
// is what the log then says. With stopped, the host asked the pass to stop before its
// end: then there is one try. A host that asks later waits for the tries, since the
// body is over and its end must not be lost. An error that a second try cannot change
// is not tried again. The lease is not renewed any more after a failure, so the tries
// come to an end.
func (p *pass) whileHeld(stopped bool, again string, try func() error) error {
	for wait := settleAgain; ; wait *= 2 {
		err := try()
		if err == nil || errors.Is(err, journal.ErrLeaseLost) || errors.Is(err, workflow.ErrMisuse) || errors.Is(err, workflow.ErrNotFound) {
			return err
		}
		if errors.Is(err, journal.ErrTooSlow) || isDamaged(err) { // the lease has less time left than this try had, or a row it needs does not decode
			return err
		}
		if stopped || p.lease.past() {
			return err
		}
		p.e.logf(slog.LevelWarn, again, "run", p.id, "err", err)
		p.lease.stop()
		<-p.e.opt.clock.NewTimer(min(wait, p.e.opt.lease/12)).C()
		if p.lease.past() {
			return err
		}
	}
}

// sendSettle is one Settle under the pass's lease.
func (p *pass) sendSettle(ctx context.Context, set journal.Settlement) ([]journal.Change, error) {
	return call(ctx, p.e, "Settle", func(ctx context.Context) ([]journal.Change, error) { return p.e.be.Settle(ctx, p.c.Lease, set) })
}

// settled is the end of a pass whose write wrote c, one of the changes cs: the
// status the store wrote, which a cancel request, a signal or a changed child may
// have made another than the pass asked for. A continue is told by a notice of its
// own first, and the end then names the new generation.
func (p *pass) settled(c journal.Change, cs []journal.Change) passEnd {
	o := journal.Observed{Left: journal.PassSettled, Status: c.Status}
	if c.Next != "" {
		o.Instance, o.Generation = c.Next, c.Generation+1
	}
	// the saved form, never res.Err: under a sealing codec the save leaves
	// out a decoder's text, which may quote the payload
	o.Err = hostkit.Shown(p.e.opt.codes, c.Status, c.Err)
	o.Call, o.Code = hostkit.Failure(p.e.opt.codes, o.Err)
	return passEnd{notice: o, next: c.Next, changes: cs}
}

// giveBack hands the run back unsettled, due after d.
func (p *pass) giveBack(ctx context.Context, d time.Duration, needs []string) passEnd {
	cs, _ := p.writeGiveBack(ctx, d, needs)
	return p.gaveBack(cs)
}

// gaveBack is the end of a run that a write changing cs gave back. The run being
// due again is no news: the pass's end says so, or no pass had started. That it
// ended cancelled instead is, and is told as any other change.
func (p *pass) gaveBack(cs []journal.Change) passEnd {
	c, ok := journal.ChangeOf(cs, p.id)
	return passEnd{notice: journal.Observed{Left: journal.PassGaveBack}, changes: cs, ownToo: ok && c.Status == journal.RunCancelled}
}

// giveBackLate gives back, due now, a run whose lease ran out before its body
// began. Left alone it would count as a job whose worker died (MaxReclaims),
// though nothing ran. When another worker has the run by now, the give-back is
// refused by its token and changes nothing.
func (p *pass) giveBackLate(ctx context.Context) passEnd {
	p.e.logf(slog.LevelWarn, "the lease ran out before the body began: the run goes back", "run", p.id, "flow", p.c.Row.Flow)
	cs, err := p.writeGiveBack(ctx, 0, nil)
	if err == nil {
		p.e.wake.notify()
	}
	c, ok := journal.ChangeOf(cs, p.id)
	switch {
	case errors.Is(err, journal.ErrLeaseLost):
		return left(journal.PassLeaseLost)
	case err != nil: // logged
		return left(journal.PassSettleFailed)
	case ok && c.Status == journal.RunCancelled: // asked to cancel meanwhile: the give-back ended it
		return p.settled(c, cs)
	case ctx.Err() != nil:
		return passEnd{notice: journal.Observed{Left: journal.PassStopped}, changes: cs}
	}
	return passEnd{notice: journal.Observed{Left: journal.PassGaveBack}, changes: cs}
}

// writeGiveBack is giveBack's write: it answers what it changed and tells nobody.
// It asks for the time as settle does, and sends the write once. A failure is logged
// here, but for a lease that is another's by now.
func (p *pass) writeGiveBack(ctx context.Context, d time.Duration, needs []string) ([]journal.Change, error) {
	stopped := ctx.Err() != nil
	ctx = context.WithoutCancel(ctx)
	now, err := p.timeOfEnd(ctx, stopped)
	if err != nil {
		p.e.logf(slog.LevelWarn, "give back failed: no clock", "run", p.id, "err", err)
		return nil, err
	}
	set := journal.Settlement{
		Run:        p.id,
		Abandon:    true,
		Now:        now,
		NeedsKey:   p.keepable(needs),
		BodyUnsure: p.body.unsure,
		BodyKeyed:  p.body.keyed,
		Unbegun:    !p.body.began,
	}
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

// keepable is needs without those that no store could look for, which are logged: with one
// of them the run would be given back to no worker. Without it any worker tries it again.
func (p *pass) keepable(needs []string) []string {
	return slices.DeleteFunc(slices.Clone(needs), func(need string) bool {
		err := hostkit.CheckNeed(need)
		if err != nil {
			p.e.logf(slog.LevelError, "the codec named a key that no run can wait for", "run", p.id, "err", err)
		}
		return err != nil
	})
}

// holding runs fn while the run is leased and before the pass. When fn
// panics (a host's Observer), the run is given back first, after the
// give-back delay so a broken observer does not run it in circles, and the
// panic is logged: the worker lives on. What the give-back changed is put into
// end.
func (p *pass) holding(ctx context.Context, end *passEnd, fn func()) (ok bool) {
	defer func() {
		if ok {
			return
		}
		r := recover()
		end.changes, _ = p.writeGiveBack(ctx, p.e.opt.giveBack, nil)
		p.e.logf(slog.LevelError, "an observer panicked before the pass; the run was given back", "run", p.id, "panic", r)
	}()
	fn()
	return true
}

// tooManyLeft says why a run may not end: its end, or its next generation, also
// stops the children still at work, in the same write, and the settle ran into the
// lease. The next pass tries the same again, so the line has what a person can do.
// With fewer than startChunk such children it says nothing: they do not take a
// lease. Nor for a run that was asked to cancel: the claims end that one part by
// part. The look at the children has a tenth of a lease.
func (e *Engine) tooManyLeft(ctx context.Context, run workflow.RunID, set journal.Settlement, err error) {
	if !errors.Is(err, context.DeadlineExceeded) || !set.Status.Ended() && set.Continue == nil {
		return
	}
	vw, err := backend.As[backend.Viewer](e.be, backend.CapView)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, e.opt.lease/10)
	defer cancel()
	v, err := call(ctx, e, "View", func(ctx context.Context) (journal.View, error) { return vw.View(ctx, run) })
	if err != nil || v.CancelAsked {
		return // the settle's own error is logged already
	}
	n := e.childrenAtWork(ctx, v.Children)
	if n.live < startChunk && (!n.cutShort || n.started < startChunk) {
		return
	}
	atWork := fmt.Sprintf("%d or more", n.live)
	if n.cutShort {
		atWork = "not counted in time"
	}
	e.logf(slog.LevelWarn, "the run may not be able to end: its end also stops its children that are still at work, and that may take longer than the lease. Use a longer Lease, or cancel those children first: Engine.CancelMatching does it by flow, and takes the runs of that flow that other parents started too",
		"run", run, "flow", v.Flow, "children_started", n.started, "at_work", atWork, "child_flows", n.flows)
}

// childCount is what childrenAtWork found.
type childCount struct {
	started  int      // the children the run started, but for detached ones
	live     int      // of them, those still at work; it stops at startChunk
	flows    []string // the flows of the live ones, sorted
	cutShort bool     // a read failed, so live is not all of them
}

// childrenAtWork counts the children of a run that have not ended. It reads the
// youngest first, since they are the likeliest to be at work.
func (e *Engine) childrenAtWork(ctx context.Context, children []journal.ChildLink) (n childCount) {
	flows := map[string]bool{}
	for _, l := range slices.Backward(children) {
		if l.Detached {
			continue
		}
		n.started++
		if n.live == startChunk || n.cutShort { // enough to know, or no time to
			continue
		}
		row, err := call(ctx, e, "Get", func(ctx context.Context) (backend.RunRow, error) {
			return e.be.Get(ctx, workflow.RunRef{ID: l.Run}) // the link stays when the child has ended
		})
		switch {
		case errors.Is(err, workflow.ErrNotFound):
		case err != nil:
			n.cutShort = true
		case !row.Status.Ended():
			n.live++
			flows[row.Flow] = true
		}
	}
	n.flows = slices.Sorted(maps.Keys(flows))
	return n
}
