package engine

import (
	"context"
	"flag"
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
		p.tellBeforePass(p.giveBackLate(ctx))
		return
	}
	if res, over := p.overdue(k.ctx); over { // before admission: a full key never holds back the timeout
		p.tellBeforePass(p.settle(ctx, k, res))
		return
	}
	if !p.admit(k) {
		return
	}
	if k.late() { // the admission took too long; nobody was told of this pass yet
		p.tellBeforePass(p.giveBackLate(ctx))
		return
	}
	// the one notice that ends the pass, sent once whatever way it ends; a
	// panic below gives the run back (runPass), and so does an Observer that
	// panics on the running notice, which some observers may have seen
	end := journal.Observed{Left: journal.PassGaveBack}
	defer func() { p.emit(end); p.tellOthers() }()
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

// deadline is when the run's whole-run timeout ends it, false when it has none.
func (p *pass) deadline() (time.Time, bool) {
	limit := hostkit.SettingsOf(p.def).Timeout
	return p.c.Begun.TimeoutFrom.Add(limit), limit > 0
}

// timedOut is the end of a pass whose run is past its deadline.
func (p *pass) timedOut() journal.PassResult {
	return journal.PassResult{End: journal.PassCancelled, Err: hostkit.RunTimeout, Saved: p.e.saved(hostkit.RunTimeout)}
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

// inTest reports whether this program is a test binary: there the goroutine
// check runs on every pass.
func inTest() bool { return flag.Lookup("test.v") != nil }
