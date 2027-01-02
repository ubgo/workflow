package engine

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/internal/lookup"
	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// ErrMovedOn is returned by ResetAt when the run is no longer at the attempt and
// generation the caller read, so the plan it showed may no longer be right, and by PlanReset
// for a call that only an earlier attempt or generation made. Nothing was changed: read the
// run again, plan again, and ask again.
var ErrMovedOn = errors.New("engine: the run moved on since it was read")

// Cancel stops a run for good. A run that waits, is queued, failed or changed
// ends at once. One that runs gets a request: its pass is stopped and the run
// ends as cancelled soon after, unless it finished in the meantime. Its children
// that are not detached are cancelled too. Asking again while it still runs is no
// error.
//
// It gives nothing back: the body does not run again. To stop a run and refund, send a
// signal that the flow waits for, or cancel it and call undo.Run (package undo).
//
// It returns ErrRunEnded when the run is done or cancelled already, ErrNotFound
// when there is no such run, and ErrMisuse for a ref by a key that is not kept.
func (e *Engine) Cancel(ctx context.Context, ref workflow.RunRef) error {
	if err := hostkit.HostCall(ctx, "Cancel"); err != nil {
		return err
	}
	row, err := e.target(ctx, ref, "cancel")
	if err != nil {
		return err
	}
	cs, err := e.be.Cancel(ctx, row.ID)
	if err != nil {
		return err
	}
	e.wrote(cs) // no change for a run its pass holds: that pass ends it and says so
	return nil
}

// Resume lets a failed or changed run continue from where it stopped, with
// everything it saved kept, the failure of a call too. Use it after you fixed the
// code of the flow, or put back a deploy whose code did not fit. A call that failed
// for good, in an outage for example, fails the run again: to make that call again,
// use Reset.
//
// It returns ErrMisuse for a run that saved no call, which has no place to continue from:
// a plain job, and a flow that stopped before its first call, such as on an input that the
// code cannot read. Reset it from journal.FromBody. It returns ErrMisuse too for a child
// whose parent already used its failure; ErrRunEnded for a run that has ended; and
// ErrNotFound when there is none.
//
// A run that stopped because a child of it changed, as its error says, goes on by
// itself when the child is resumed or reset: act on the child, since the run alone
// would stop again.
func (e *Engine) Resume(ctx context.Context, ref workflow.RunRef) error {
	if err := hostkit.HostCall(ctx, "Resume"); err != nil {
		return err
	}
	row, err := e.target(ctx, ref, "resume")
	if err != nil {
		return err
	}
	cs, err := e.be.Resume(ctx, row.ID)
	if err != nil {
		return err
	}
	e.wrote(cs)
	return nil
}

// Reset runs a part of a run again: it keeps the results saved before the call
// that req.From names, and that call and all after it are made again. Look at
// PlanReset first: calls that already paid or sent something are made a second
// time, and only their keys keep the other side from doing it twice. A run that is
// done can be reset too: from FromStart it does all the work of its generation again.
//
// For a failed run, ResetPoints of package engine/history says at which calls to begin, the
// best one first: a failed call, or a Spawn with a failed child. When it says none, the flow's own
// code failed: correct it and use [Engine.Resume], which keeps all that was saved.
// FromStart does everything again. ExampleEngine_Reset_failedChild shows it.
//
// A failed child that gave something back, or may have, cannot start again: the reset is
// refused with a [journal.ForwardError]. To give back the rest, call undo.Run, as
// [workflow.Compensating] says.
//
// A reset stays inside the current generation. What those before a ContinueAsNew did
// is not done again, also not from FromStart.
//
// A child that still runs is asked to stop. A charge that it has under way is saved all
// the same, and when the child starts again and the action sends no key, that charge is
// made a second time and nobody is asked. StillRunning of the plan counts such children:
// cancel them, or wait until they end, and plan again.
//
// A run that waits, for a signal or a time, can be reset too. It returns ErrLeaseLost
// while a worker or another operator holds the run (cancel it, or wait), ErrRunEnded
// for a cancelled run, ErrExists when another run holds the key by now, and ErrMisuse
// for a request that does not fit the run, with a text that says what would.
func (e *Engine) Reset(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest) error {
	return e.reset(ctx, ref, req, nil)
}

// RunAt is the attempt and generation a run was at when the caller read it
// (RunRow.Attempt, RunRow.Generation). A field that is 0 is not checked.
type RunAt struct {
	Attempt    int // RunRow.Attempt; 0: not checked
	Generation int // RunRow.Generation; 0: not checked
}

// ResetAt is Reset for a run that a person looked at first: it returns
// ErrMovedOn, and changes nothing, when the run is no longer at the attempt and
// generation in at. Use it when a page shows a plan and a button carries it out.
// A Resume changes neither. So when somebody resumed the run meanwhile and it failed
// again at a later call, this is not noticed: compare journal.View.Anchor too.
// Neither is a child that went on, and may have charged meanwhile. The Mark of the plan
// notices both: give it in req.Seen, and the reset returns journal.ErrPlanChanged.
// Nothing can move the run between the check and the reset. Its other errors are
// those of Reset.
func (e *Engine) ResetAt(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest, at RunAt) error {
	return e.reset(ctx, ref, req, &at)
}

func (e *Engine) reset(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest, at *RunAt) error {
	if err := hostkit.HostCall(ctx, "Reset"); err != nil {
		return err
	}
	row, err := e.target(ctx, ref, "reset")
	if err != nil {
		return err
	}
	lease, err := e.be.AcquireForOperator(ctx, row.ID)
	if err != nil {
		return err
	}
	if err := e.stillAt(ctx, row.ID, at); err != nil {
		e.giveBackOperator(ctx, row.ID, lease)
		return err
	}
	if req.Now.IsZero() {
		if req.Now, err = e.now(ctx); err != nil {
			e.giveBackOperator(ctx, row.ID, lease)
			return err
		}
	}
	cs, err := e.be.Reset(ctx, row.ID, lease, req)
	if err != nil {
		e.giveBackOperator(ctx, row.ID, lease)
		return err
	}
	e.wrote(cs)
	return nil
}

// stillAt reads the run under the operator lease and refuses it when it is
// no longer where at says.
func (e *Engine) stillAt(ctx context.Context, id workflow.RunID, at *RunAt) error {
	if at == nil || *at == (RunAt{}) {
		return nil
	}
	row, err := e.be.Get(ctx, workflow.RunRef{ID: id})
	if err != nil {
		return err
	}
	if at.Attempt != 0 && row.Attempt != at.Attempt || at.Generation != 0 && row.Generation != at.Generation {
		return fmt.Errorf("%w: run %s is at attempt %d, generation %d", ErrMovedOn, id, row.Attempt, row.Generation)
	}
	return nil
}

// giveBackOperator ends an operator lease whose change failed, the run left
// as it was. It has ten seconds of its own: the change may have failed because
// the caller's ctx ended, whose values (a trace) still go with it.
func (e *Engine) giveBackOperator(ctx context.Context, run workflow.RunID, lease journal.Lease) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, _ = e.be.Settle(ctx, lease, journal.Settlement{Run: run, Abandon: true})
}

// PlanReset says what a Reset with the same request would do, and changes nothing: which calls
// run again, and which of them have an effect outside that has no key. It names each Do of the
// run itself that goes out again under a key first sent a day ago or more, since a provider may
// have forgotten it; for those of its children look at their own pages. Show it to the person
// who decides. It needs a backend that can show histories (ErrUnsupported, backend.CapView).
// Where Reset would refuse, it returns the same error: for a running run
// (journal.ErrLeaseLost), a cancelled one (ErrRunEnded), a done one whose key another run has
// now (ErrExists), and a child whose parent took its end (ErrMisuse: plan for the parent then,
// RunRow.Parent.Run, from the call that the error names). One refusal it cannot foresee: Reset
// also returns journal.ErrLeaseLost while another operator changes the run.
//
// One error is its own: ErrMovedOn, when From names a call that an earlier attempt or
// generation made and the current attempt did not. Somebody changed the run since you read it,
// so read it again. Reset, which is not told what you saw, returns ErrNotFound there.
func (e *Engine) PlanReset(ctx context.Context, ref workflow.RunRef, req journal.ResetRequest) (journal.ResetPlan, error) {
	vw, err := backend.As[backend.Viewer](e.be, backend.CapView)
	if err != nil {
		return journal.ResetPlan{}, err
	}
	row, err := e.target(ctx, ref, "plan a reset") // refused where Reset is
	if err != nil {
		return journal.ResetPlan{}, err
	}
	if err := e.resettable(ctx, row); err != nil {
		return journal.ResetPlan{}, err
	}
	v, err := vw.View(ctx, row.ID)
	if err != nil {
		return journal.ResetPlan{}, err
	}
	plan, err := journal.PlanReset(v, req, func(id workflow.RunID) (journal.View, error) { return vw.View(ctx, id) })
	if errors.Is(err, workflow.ErrNotFound) && onlyBefore(v, req.From) { // not wrapped: the run itself is there
		return plan, fmt.Errorf("%w: run %s: %v", ErrMovedOn, v.Run, err)
	}
	if err != nil {
		return plan, err
	}
	now, err := e.now(ctx)
	if err != nil {
		return journal.ResetPlan{}, err
	}
	plan.Notes = append(plan.Notes, notesOnOldKeys(v, plan, now)...)
	return plan, nil
}

// onlyBefore reports whether an earlier attempt or generation of the run made the call
// key, and the current attempt did not.
func onlyBefore(v journal.View, key string) bool {
	has := func(rs []journal.Record) bool {
		return slices.ContainsFunc(rs, func(r journal.Record) bool { return r.Key == key })
	}
	return !has(v.Records) && slices.ContainsFunc(v.Past, func(s journal.Stretch) bool { return has(s.Records) })
}

// notesOnOldKeys name the calls of the run's own that go out again under a key first sent a day ago
// or more, by whichever attempt: a provider counts from the first request. Nobody here knows how
// long it keeps a key, so a note says how old the key is, and no more.
func notesOnOldKeys(v journal.View, plan journal.ResetPlan, now time.Time) (notes []string) {
	const day = 24 * time.Hour // many providers keep a key about that long
	first := map[string]time.Time{}
	add := func(r journal.Record, key string) {
		acted := r.Status == journal.StatusDone || r.Unknown()
		if !r.Keyed || !acted || r.OnlyLooks() || r.Started.IsZero() {
			return
		}
		if t, ok := first[key]; !ok || r.Started.Before(t) {
			first[key] = r.Started
		}
	}
	for _, r := range v.Records {
		add(r, v.SentKey(r))
	}
	for _, s := range v.Past {
		for _, r := range s.Records {
			add(r, s.SentKey(r))
		}
	}
	for _, c := range plan.Again {
		t, sent := first[c.NewKey]
		if !sent || c.Kind != journal.KindDo || now.Sub(t) < day {
			continue
		}
		notes = append(notes, fmt.Sprintf("%s was first sent %d hours ago, and with the input it had it goes out again under the same key: "+
			"a provider that forgot the key since then does it a second time, so ask there first", c.Key, int(now.Sub(t).Hours())))
	}
	return notes
}

// resettable refuses the runs that a backend gives to no operator, for what the
// history of a run does not show: a running run, and a done one whose key names
// another run now.
func (e *Engine) resettable(ctx context.Context, row backend.RunRow) error {
	if row.Status == journal.RunRunning {
		return fmt.Errorf("%w: run %s is running: cancel it, or wait for it to park", journal.ErrLeaseLost, row.ID)
	}
	if row.Status != journal.RunDone || row.Key == "" {
		return nil
	}
	now, err := e.be.Get(ctx, workflow.RunRef{Flow: row.Flow, Key: row.Key})
	switch {
	case errors.Is(err, workflow.ErrNotFound):
		return nil
	case err != nil:
		return err
	case now.ID == row.ID:
		return nil
	case !holdsKey(now): // the last run of the key, which gave it up
		return nil
	}
	return fmt.Errorf("%w: run %s holds key %q now", workflow.ErrExists, now.ID, row.Key)
}

// target is lookup.Run for what acts on the run or waits for it. A key that
// is not kept is refused: the run the caller means may have ended, and a later
// one may hold its key by now.
func (e *Engine) target(ctx context.Context, ref workflow.RunRef, what string) (backend.RunRow, error) {
	row, err := lookup.Run(ctx, e.be, ref)
	if err == nil && ref.ID == "" && row.Instance == "" { // pruned: its key is kept, its row no longer says so
		return backend.RunRow{}, prunedRun(row)
	}
	if err == nil && ref.ID == "" && !row.KeepKey && !row.LibraryKey {
		return backend.RunRow{}, fmt.Errorf("%w: %s by the key %q, which is not kept, so a later run may hold it by now: use the run's id, or start the run with KeepKey", workflow.ErrMisuse, what, ref.Key)
	}
	return row, err
}

// prunedRun is the answer about a run of which only the kept key is left.
func prunedRun(row backend.RunRow) error {
	return fmt.Errorf("%w: run %s ended as %s, and its history is pruned", workflow.ErrRunEnded, row.ID, row.Status)
}

// Query lists runs by flow, status, labels and end time, one page at a time.
// Give the Next of a page as After of the next query; it is empty on the last
// page. A child that failed is among the failed runs only until its parent ends:
// then it is cancelled, with its error kept, unless it is detached (see
// [workflow.Group.Done]). Until then it stands beside its parent, also when the parent
// has used its failure already. Such a child is repaired through the parent
// (RunRow.Parent), a detached one too: Resume and Reset of the child alone are refused,
// and the error names the call to reset the parent from. Two are reset alone: one of a
// Spawn whose other children are still at work, unless the flow took its
// [workflow.Group.Ended], and a detached one whose parent was cancelled, went on with
// ContinueAsNew or is pruned.
//
// When some runs of the page cannot be read it returns the others, and a
// *backend.DamagedError that names them. It returns ErrUnsupported when the backend
// cannot query (backend.CapQuery).
func (e *Engine) Query(ctx context.Context, q backend.RunQuery) (backend.RunPage, error) {
	qr, err := backend.As[backend.Querier](e.be, backend.CapQuery)
	if err != nil {
		return backend.RunPage{}, err
	}
	return qr.Query(ctx, q)
}

// cancelChunk is how many runs one CancelMatching of the backend cancels.
const cancelChunk = 500

// CancelMatching cancels the runs that match q, up to q.Limit of them, or all when it is 0, and
// returns how many it cancelled or asked to stop. Runs that are started while it works are among
// them, so without a Limit it may go on as long as new ones come: stop what starts them first
// (PauseSchedule for a schedule). Each one ends as with Cancel, so it gives nothing back. Name the
// flow: a query for all failed runs takes the undos that failed too (undo.FlowName), and those are
// never made again. It works in parts of 500, so when it returns an error, the runs counted so far
// are cancelled and calling it again continues. Runs that cannot be read stop no other: it cancels
// the rest, and returns the count and a *backend.DamagedError that names them. It returns ErrMisuse
// for a Limit below 0, and ErrUnsupported when the backend cannot query (backend.CapQuery).
func (e *Engine) CancelMatching(ctx context.Context, q backend.RunQuery) (int, error) {
	if err := hostkit.HostCall(ctx, "CancelMatching"); err != nil {
		return 0, err
	}
	qr, err := backend.As[backend.Querier](e.be, backend.CapQuery)
	if err != nil {
		return 0, err
	}
	if q.Limit < 0 { // a caller that counted down too far must not cancel everything
		return 0, fmt.Errorf("%w: CancelMatching with a Limit of %d: 0 is all that match", workflow.ErrMisuse, q.Limit)
	}
	total, limit := 0, q.Limit
	var damaged *backend.DamagedError
	for limit == 0 || total < limit {
		q.Limit = cancelChunk
		if limit > 0 {
			q.Limit = min(cancelChunk, limit-total)
		}
		n, cs, err := qr.CancelMatching(ctx, q)
		total += n
		if n > 0 {
			e.wrote(cs)
		}
		damaged = nil // each part looks from the first run on, so its answer is the full one
		if err != nil && !errors.As(err, &damaged) || n == 0 {
			return total, err
		}
	}
	if damaged != nil {
		return total, damaged
	}
	return total, nil
}

// Pause keeps workers from taking runs of a queue or a flow until Unpause. Use it when a
// service those runs need is down. Runs can still be started, and passes that run already
// finish. A run that waits, for a signal or a child, is not taken again either until then:
// to hold only new work, put the place where it begins into a small flow of its own, and
// pause that one. To hold the work of one customer or campaign and not of all, give the flow
// a LimitBy with a key for each, and call SetLimit with that key and backend.MaxRuns(0): a
// run that has its place already goes on, and with SkipWhenFull a Start is refused and not
// kept. It stays so until the next SetLimit for the key, such as one with the number it had:
// see [Engine.SetLimit], also for a key that a [MaxOf] answers, which ends such a hold.
// Schedules go on too, and their runs all start at the Unpause: see PauseSchedule. Time limits go on meanwhile: those of waits, the Until of a Retry,
// so that a call whose time passed fails with no other try, and the Timeout of the whole
// run: a run whose Timeout passed is cancelled after the Unpause, before it does anything
// more, and a cancelled run cannot be reset. It holds for every process and stays after a
// restart. Pausing twice is no error. It returns ErrMisuse for a target that names both a
// queue and a flow or that no run can have, and ErrUnsupported when the backend cannot pause
// (backend.CapPause).
func (e *Engine) Pause(ctx context.Context, t backend.PauseTarget) error {
	return e.setPaused(ctx, t, true)
}

// Unpause lets workers take the runs of a paused queue or flow again. A target
// that is not paused is no error. Its errors are those of Pause.
func (e *Engine) Unpause(ctx context.Context, t backend.PauseTarget) error {
	return e.setPaused(ctx, t, false)
}

func (e *Engine) setPaused(ctx context.Context, t backend.PauseTarget, paused bool) error {
	if err := hostkit.HostCall(ctx, "Pause or Unpause"); err != nil {
		return err
	}
	p, err := backend.As[backend.Pauser](e.be, backend.CapPause)
	if err != nil {
		return err
	}
	if t.Queue != "" && t.Flow != "" {
		// a backend matches one or the other: both would pause nothing
		return fmt.Errorf("%w: a pause names a queue or a flow, not both", workflow.ErrMisuse)
	}
	if err := cmp.Or(hostkit.CheckQueue(t.Queue), hostkit.CheckFlow(t.Flow)); err != nil {
		return err
	}
	if err := p.SetPaused(ctx, t, paused); err != nil {
		return err
	}
	e.wake.notify()
	return nil
}

// Paused lists the paused queues and flows. It returns ErrUnsupported when the
// backend cannot pause (backend.CapPause).
func (e *Engine) Paused(ctx context.Context) ([]backend.PauseTarget, error) {
	p, err := backend.As[backend.Pauser](e.be, backend.CapPause)
	if err != nil {
		return nil, err
	}
	return p.Paused(ctx)
}

// Prune deletes up to n runs that are done or cancelled and ended before the given time,
// with their histories, and returns how many. Most programs set Retention instead, and
// the workers do it. A child stays while its parent exists, unless the parent went on
// with ContinueAsNew and the generation that started the child was deleted; the undo of a
// run (package undo) stays while that run exists. So call it until it returns 0 to delete
// everything that may go. An n of 0 or below deletes nothing and returns 0 at once. The
// key of a run started with KeepKey stays until KeptKeys after the run's end. It returns
// ErrUnsupported when the backend cannot prune (backend.CapPrune).
func (e *Engine) Prune(ctx context.Context, before time.Time, n int) (int, error) {
	if err := hostkit.HostCall(ctx, "Prune"); err != nil {
		return 0, err
	}
	p, err := backend.As[backend.Pruner](e.be, backend.CapPrune)
	if err != nil {
		return 0, err
	}
	now, err := e.now(ctx)
	if err != nil {
		return 0, err
	}
	return p.Prune(ctx, backend.PruneRequest{Before: before, KeysBefore: e.keysBefore(now), N: n})
}

// keysBefore is when a run must have ended for a prune to forget its kept key.
func (e *Engine) keysBefore(now time.Time) time.Time {
	return now.Add(-e.opt.keptKeys)
}

// Nodes lists the workers that gave a sign of life within the given time, with
// the flow versions each one runs. A worker that stopped cleanly is not in it.
// It returns ErrUnsupported when the backend keeps no list (backend.CapNodes).
func (e *Engine) Nodes(ctx context.Context, within time.Duration) ([]backend.NodeInfo, error) {
	nk, err := backend.As[backend.NodeKeeper](e.be, backend.CapNodes)
	if err != nil {
		return nil, err
	}
	return nk.Nodes(ctx, within)
}

// Move pins a run that has not ended to another version of its flow: the body of
// that version runs its next pass. Use it for a run whose old code has a bug or
// is gone. The new code must fit the history of the run, else the run stops as
// changed; replay the history first (workflowtest.Replay).
//
// Info(ctx).Version stays the version the run started on. So a run moved back
// from 2 to 1 needs the body of version 1 until it ends: a body of version 2
// with UpgradeFrom(1) that branches on Info takes the way of 2 for it. The run
// then stops as changed before a new call is made; put the body of 1 back and
// Resume. Only a way that makes all the saved calls first, and then others of its
// own, goes on.
//
// A run that lives on with ContinueAsNew may have a state that version 2 converted
// (workflow.ContinueFrom). The body of 1 then reads the fields it knows as zero, with no
// error: move such a run back only when 1 can read that state.
//
// The run stays in its queue, with its priority and its labels, also when that version
// names another queue in Define (workflow.Queue): some worker that has the version must
// serve the queue of the run. Its limits, its timeout and its retry policies are those of
// that version from the next pass on.
//
// It returns ErrMisuse for a version that no body here and no running worker
// serves, ErrRunEnded for a run that has ended, ErrNotFound when there is none,
// and ErrUnsupported when the backend cannot move runs (backend.CapMove).
func (e *Engine) Move(ctx context.Context, ref workflow.RunRef, version int) error {
	if err := hostkit.HostCall(ctx, "Move"); err != nil {
		return err
	}
	mv, err := backend.As[backend.Mover](e.be, backend.CapMove)
	if err != nil {
		return err
	}
	row, err := e.target(ctx, ref, "move")
	if err != nil {
		return err
	}
	if err := e.servedSomewhere(ctx, row.Flow, version); err != nil {
		return err
	}
	if err := mv.Move(ctx, row.ID, version); err != nil {
		return err
	}
	e.wake.notify()
	return nil
}

// MoveMatching moves up to n runs of one flow and version, each as Move does, and returns
// how many. Call it until it returns 0, which may not come while new runs are started on
// that version; an n of 0 or below moves none and returns 0 at once. With
// MoveFilter.NoRecords it moves only runs that fit every version: they never saved a call,
// and no worker has them. A run that a worker has is left, so 0 says that none fits now.
// It returns ErrMisuse for a version nobody serves, and for the version f names, where the
// runs are already: they would match again after each call, and it would never return 0. A
// *backend.DamagedError beside the number names the runs that cannot be read: they stay
// where they are, and stop no other. With another error too, the runs counted are moved,
// and calling it again continues. It returns ErrUnsupported when the backend cannot do it
// (backend.CapMoveMatching).
func (e *Engine) MoveMatching(ctx context.Context, f backend.MoveFilter, version, n int) (int, error) {
	if err := hostkit.HostCall(ctx, "MoveMatching"); err != nil {
		return 0, err
	}
	mv, err := backend.As[backend.BulkMover](e.be, backend.CapMoveMatching)
	if err != nil {
		return 0, err
	}
	if version == f.Pin {
		return 0, fmt.Errorf("%w: the filter selects runs of flow %s on version %d, and a move there would never end", workflow.ErrMisuse, f.Flow, version)
	}
	if err := e.servedSomewhere(ctx, f.Flow, version); err != nil {
		return 0, err
	}
	moved, err := mv.MoveMatching(ctx, f, version, n)
	if moved > 0 {
		e.wake.notify()
	}
	return moved, err
}

// servedSomewhere refuses a version that neither a body here nor a live node
// serves exactly, so a typo never strands a run.
func (e *Engine) servedSomewhere(ctx context.Context, flow string, version int) error {
	if _, here := e.bodies.exact(flow, version); here {
		return nil
	}
	return e.backend(ctx, "Nodes", func(ctx context.Context) error { return lookup.NeedLiveNode(ctx, e.be, flow, version) })
}
