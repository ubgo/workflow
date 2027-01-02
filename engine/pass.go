package engine

import (
	"context"
	"flag"
	"log/slog"
	"sync/atomic"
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
	pid   string    // this pass's own id, fresh per claim, on every notice it sends
	sent  time.Time // when the claim that leased it was sent
	lease *keeper   // renews its lease until the pass is over
	body  bodyState
	slow  atomic.Pointer[slowWrite] // a write that was too big for its time; nil: none
}

// bodyState is what a give-back says of the body, in the words of Settlement.
type bodyState struct {
	began  bool // it began (Unbegun)
	unsure bool // it began, and no later answer speaks for it (BodyUnsure)
	keyed  bool // it is a plain job's and read its key (BodyKeyed)
}

// passEnd is how a run leaves its worker: what the observers and the log are told
// once the write that ends the pass is over (tell, tellBeforePass).
type passEnd struct {
	notice   journal.Observed // of the run itself
	next     string           // the instance of its next generation, when it continued
	changes  []journal.Change // what the write changed, the run itself among them
	ownToo   bool             // the run's own change is told with the others: notice does not say it
	explains func()           // nil, or what the log says last of a settle that failed
}

// runPass runs the pass of one claimed run, and frees its slot.
func (w *Worker) runPass(ctx context.Context, c backend.Claimed, sent time.Time) {
	defer w.passEnded()
	p := &pass{w: w, e: w.e, c: c, id: c.Row.ID, pid: journal.NewPassID(), sent: sent}
	// a panic that escapes the pass (a Backend method, a host hook the
	// contract does not catch): give the run back, log it, live on
	w.e.lives("pass", func() { p.begin(ctx) }, func() { p.tellOthers(p.giveBack(ctx, w.e.opt.giveBack, nil)) })
}

// begin keeps the lease of the run while its pass runs, and finds the body.
func (p *pass) begin(ctx context.Context) {
	p.lease = p.e.keep(ctx, p.id, p.c.Lease, p.sent)
	defer p.lease.end()
	def, ok := p.w.bodies.exact(p.c.Row.Flow, p.c.Body)
	if !ok { // the claim named a body this worker did not declare: give it back
		p.tellBeforePass(p.giveBack(ctx, 0, nil))
		return
	}
	// the stop came while the claim was in flight: nothing starts here any more
	if ctx.Err() != nil {
		p.tellBeforePass(p.giveBack(ctx, 0, nil))
		return
	}
	p.def = def
	p.run(ctx)
}

// run admits the run under its limits, runs the pass and settles it. What is told
// of the end is told here.
func (p *pass) run(ctx context.Context) {
	k := p.lease
	// the claim's answer came too late: another worker may have the run by now
	if k.late() {
		p.tellBeforePass(p.giveBackLate(ctx))
		return
	}
	if res, over := p.overdue(k.ctx); over { // before admission: a full key never holds back the timeout
		p.tellBeforePass(p.settle(ctx, k, res))
		return
	}
	if end, ok := p.admit(k); !ok {
		p.tellBeforePass(end)
		return
	}
	if k.late() { // the admission took too long; nobody was told of this pass yet
		p.tellBeforePass(p.giveBackLate(ctx))
		return
	}
	// told once whatever way the pass ends; a panic below gives the run back
	// (runPass), and so does an Observer that panics on the running notice, which
	// some observers may have seen
	end := passEnd{notice: journal.Observed{Left: journal.PassGaveBack}}
	defer func() { p.tell(end) }()
	if !p.holding(ctx, &end, func() { p.notify(journal.Observed{Status: journal.RunRunning}) }) {
		if c, ok := journal.ChangeOf(end.changes, p.id); ok && c.Status == journal.RunCancelled {
			end = p.settled(c, end.changes) // asked to cancel meanwhile: the give-back ended it, as in settle
		}
		return
	}
	p.body = bodyState{began: true, unsure: true} // until the pass says otherwise
	res := p.once(k)
	p.body = bodyState{began: res.Began, unsure: res.BodyUnsure, keyed: res.BodyKeyed}
	for _, s := range res.Unread {
		p.e.logf(slog.LevelWarn, "a Go branch failed and the flow never asked for its error: call Get on its Future",
			"run", p.id, "flow", p.c.Row.Flow, "call", s.Call, "err", s.Msg)
	}
	if res.LeftAfter > 0 {
		p.e.logf(slog.LevelWarn, "the pass is over, but code of the flow is still at work after the grace: it is left so, and another pass of the run may work beside it. Let the code obey its ctx, put long work in a call, or use a longer Grace",
			"run", p.id, "flow", p.c.Row.Flow, "grace", res.LeftAfter)
	}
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
		Journal:         leasedJournal{bounding{p.e}, k, p},
		Begun:           begun,
		Now:             now,
		Clock:           p.e.now,
		Grace:           o.grace,
		Codes:           codesOf(o.codes),
		Codec:           o.codec,
		Starter:         &starter{e: p.e, parent: p.c.Row, slow: &p.slow},
		DryRun:          p.c.Begun.Dry,
		CheckGoroutines: o.checkGoroutines || inTest(),
		MaxReclaims:     o.maxReclaims,
		Limits:          o.history,
		Observe:         p.e.observer(),
		Hooks:           p.e.hooksOf(),
		StandsStill:     p.warnStandsStill,
	}
}

// warnStandsStill logs that a Go branch keeps a pass whose body is over from ending. Nothing
// else tells of it: the run reads as running, and the error of its body is not saved yet.
func (p *pass) warnStandsStill(over time.Duration, err *journal.SavedError) {
	args := []any{"run", p.id, "flow", p.c.Row.Flow, "over_for", over}
	if err != nil {
		args = append(args, "err", err.Msg)
	}
	p.e.logf(slog.LevelWarn, "the body of the flow is over, but a Go branch of it stands still, so the run cannot end and keeps its slot: "+
		"the branch computes, or waits for what the body never gave it, such as a channel that was not closed. If it is blocked, cancel the run", args...)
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
