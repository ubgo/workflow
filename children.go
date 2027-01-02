package workflow

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// ChildOption is an option of Call. A child is a run, so it takes a run's
// options, not a call's. What counts is the option at the time the child is started: see
// [Queue] for one that is started again.
type ChildOption interface{ childOpt(*childSettings) }

// SpawnOption is an option of Spawn.
type SpawnOption interface{ spawnOpt(*childSettings) }

type childSettings struct {
	timeout              time.Duration
	queue                string
	each, counts, detach bool
}

type spawnFunc func(*childSettings)

func (f spawnFunc) spawnOpt(s *childSettings) { f(s) }

// ReportEach makes the group send Ended once per child as it ends, beside
// Done: wait on it twice for "two of the three quotes are in". What a child that runs
// again sends, and what comes last, is at Group.Ended.
func ReportEach() SpawnOption { return spawnFunc(func(s *childSettings) { s.each = true }) }

// CountsOnly leaves the children's outputs out of Done, so a group of ten
// thousand does not put every output into the parent's history.
func CountsOnly() SpawnOption { return spawnFunc(func(s *childSettings) { s.counts = true }) }

// DetachOption is what Detach returns, for Call and Spawn alike.
type DetachOption interface {
	ChildOption
	SpawnOption
}

type detachOption struct{}

func (detachOption) childOpt(s *childSettings) { s.detach = true }
func (detachOption) spawnOpt(s *childSettings) { s.detach = true }

// Detach lets the children run on when the parent is cancelled, ends done or goes on with
// ContinueAsNew. Without it each child still live then gets a cancel request. The Timeout of a
// Call leaves a detached child running too: the call fails, and the child goes on beside
// whatever the parent does next. A reset of the call that made the child, or NextKey on a call
// above it, asks a detached child to stop all the same.
//
// The Done of a detached group is sent as for any other, to the generation that made it.
//
// Spawn of one input with Detach starts a job and goes on without it. When that job fails,
// only a reset of its parent repairs it, also after the parent is done: Resume and Reset of
// the child alone are refused, and what the parent did after the call is made again too. The
// child can be reset alone only once the parent was cancelled, went on with ContinueAsNew or
// is pruned. For work that a person must be able to repair without the parent, start a flow
// in an action ([Flow.Start] in a [Do]): that run has no parent. Nothing cancels it with
// this one, and no Done tells how it ended. Take that also for work that lives long after this
// run: package undo gives back nothing of a run while a child of it works, detached or not.
//
// Package undo does not look into a run that an action started. It sees the Do alone, and wants
// the Undo of that action. So when such a run pays money back, cancel it before undo.Run, or
// wait for its end: it could still pay beside what undo gives back.
func Detach() DetachOption { return detachOption{} }

// identity is what a Call or Spawn of a flow is saved as: the flow's name and
// what changes its meaning, never the child's version, so a bump of the child
// never stops a waiting parent.
func (s childSettings) identity(flow string) string {
	for _, o := range []struct {
		on   bool
		name string
	}{{s.each, " each"}, {s.detach, " detach"}, {s.counts, " counts"}} {
		if o.on {
			flow += o.name
		}
	}
	return flow
}

// Call starts a child run and waits for its result; no worker is held meanwhile. The child
// is named by the call's id, its input and how many equal calls came before, so a crash
// never starts a second one, a reset of the parent from here starts the same child again
// from its start (a new one for a call that it names in NextKey), and another input makes
// another child: pass ids, and load the data inside the child, when that data may be
// corrected. The id may repeat in a loop: a second Call with an equal input starts a
// second child, which does the work once more.
//
// A child that failed or was cancelled gives a *CallError that wraps the
// child's *RunError. A child that stops as changed stops the parent as
// changed too, until the child is fixed. A Call does not retry: the child's
// own calls do.
//
// A child gets from its parent the labels, the priority, and whether it is a dry run. It has
// these of its own: the queue, from the option [Queue] or else its flow's; the limits and the
// Timeout of its flow, beside the Timeout of the call; and no source. An engine can change
// its labels, source, queue and priority with engine.InterceptStart.
func Call[In, Out any](ctx Ctx, id string, child Flow[In, Out], in In, opts ...ChildOption) (Out, error) {
	var zero Out
	var set childSettings
	for o := range given(opts) {
		o.childOpt(&set)
	}
	if err := cmp.Or(child.Err(), hostkit.CheckQueue(set.queue)); err != nil {
		return zero, misuse(ctx, err)
	}
	canon, err := canonical(in)
	if err != nil {
		return zero, misuse(ctx, err)
	}
	m, err := resolveCall(ctx, call{id: id, kind: journal.KindCall, what: set.identity(child.Name()), canon: canon, in: reflect.TypeFor[In]()})
	if err != nil {
		return zero, err
	}
	p, r := m.sc.p, m.rec
	switch {
	case m.found && r.Status == journal.StatusDone:
		return savedResult[Out](p, r)
	case m.found && r.Status == journal.StatusFailed:
		return zero, p.callError(r)
	case m.found && p.req.Replay:
		return zero, p.park(m.sc)
	}
	if !m.found {
		now, err := p.clock()
		if err != nil {
			return zero, err
		}
		r = journal.Record{
			Key:      m.key,
			ID:       id,
			Kind:     journal.KindCall,
			Action:   set.identity(child.Name()),
			Status:   journal.StatusRunning,
			Attempt:  p.run.Attempt,
			Detached: set.detach,
			Started:  now,
		}
		r.Compensates = compensates(ctx)
		if set.timeout > 0 {
			r.WakeAt = now.Add(set.timeout)
		}
		if err = m.bad; err == nil {
			r.InputFP, r.Request = m.fp, journal.CallChild(requestKey(p.run.Instance, id, m.hash[:hashDigits], m.n), child.Name())
			if set.timeout < 0 {
				err = fmt.Errorf("%w: the time for child %s was over %v before the call was reached", ErrTimeout, child.Name(), -set.timeout)
			}
		}
		if err == nil {
			r.Child = journal.WithDecline(r.Request, p.run.Declines[r.Request])
			r.Canon, err = p.seal(m.key, journal.PayloadInput, canon, set.timeout)
		}
		if err != nil {
			return zero, p.notStarted(r, err)
		}
		r.Input = r.Canon
		if err := p.put(r); err != nil {
			return zero, err
		}
	}
	req := p.spawnRequest(r, child, set, []journal.SpawnItem{{
		Key:      r.Child,
		Identity: r.Request,
		Input:    canon,
	}}, writerOf[In](child.Name(), child.Version()))
	req.Call, req.Until = true, r.WakeAt
	// A child still stopping is awaited as a started one: the record stays running,
	// so the next pass asks again.
	if err := p.startChildren(&r, req); err != nil && !errors.Is(err, journal.ErrStopping) {
		return zero, err
	}
	return awaitChild[Out](m.sc, r, child.Name(), set)
}

// notStarted fails a Call or Spawn whose input the codec could not take:
// nothing was started, so it is a definite no.
func (p *pass) notStarted(r journal.Record, err error) error {
	if err = p.interruptedOr(err); isGiveBack(err) || p.interrupted() != nil {
		return p.halt(err)
	}
	saved, no := p.finalError(r, unsentError{err}) // while r still names its request
	r.InputFP = ""
	r.Request, r.Meant = "", r.Request
	r.Child = ""
	r.Tries = 1
	return p.failSaved(r, saved, no)
}

// awaitChild takes the child's end, times out, or parks.
func awaitChild[Out any](sc *scope, r journal.Record, flow string, set childSettings) (Out, error) {
	var zero Out
	p := sc.p
	slot := source{name: p.addressOf(r).EndSignal(), internal: true}
	sig, ok := p.takeSignal([]source{slot}, r.WakeAt, 0)
	now, err := p.clock()
	if err != nil {
		return zero, err
	}
	due := !r.WakeAt.IsZero() && !now.Before(r.WakeAt)
	if !ok {
		if err := p.refreshSignals(); err != nil {
			return zero, p.halt(err)
		}
		sig, ok = p.takeSignal([]source{slot}, r.WakeAt, 0)
	}
	switch {
	case ok:
		return takeChildEnd[Out](p, r, flow, sig, now)
	case due:
		return zero, p.childTimedOut(r, flow, set.detach, now)
	}
	return zero, p.park(sc, journal.Waiting{Kind: journal.KindCall, Key: r.Key, Child: r.Child, Until: r.WakeAt})
}

// takeChildEnd saves the call as its child ended: with its result, or failed.
func takeChildEnd[Out any](p *pass, r journal.Record, flow string, sig journal.Record, now time.Time) (Out, error) {
	var zero Out
	var e journal.ChildEnd
	if err := unmarshal(sig.Output, &e); err != nil {
		return zero, p.halt(changedBy(decodeError("the end of child "+r.Child, "the library", "journal.ChildEnd", err)))
	}
	r.Took = sig.Key
	r.Ended = now
	r.Tries = 1
	r.NoEffect, r.NothingLeft, r.Untold, r.UntoldMore = e.NoEffect, e.NothingLeft, e.Untold, e.UntoldMore
	if e.Status != StatusDone {
		return zero, p.childFailed(r, e)
	}
	plain, err := openPayload(p.base, p.codec, e.Codec, childInfo(e), e.Out)
	var v Out
	if err == nil {
		err = decodeSaved(plain, &v)
	}
	if err != nil { // before it is taken, so a fixed deploy can take it
		writer := e.Writer
		if writer == "" {
			writer = "flow " + flow
		}
		return zero, p.halt(p.unreadable(err, decodeError("the result of child "+r.Child, writer, writerOf[Out](p.flow, p.version), err)))
	}
	r.Status, r.Definite = journal.StatusDone, true
	if err := p.sealOutput(&r, plain, 0); err != nil { // the end stays kept, so nothing is done twice for it
		return zero, p.halt(p.interruptedOr(err))
	}
	return v, p.put(r)
}

// childFailed saves the call of a child that failed or was cancelled.
func (p *pass) childFailed(r journal.Record, e journal.ChildEnd) error {
	msg, code := e.Err, e.Code
	if msg == "" {
		msg = "the child run ended " + string(e.Status)
	}
	if e.Status == StatusCancelled {
		code = joinCode(code, "cancelled")
	}
	if whole := journal.AsPartial(code); journal.IsPartialCode(whole) { // what the child says of itself, and that alone
		if but := p.olderWork(r, true); but != "" {
			msg += "; but an earlier attempt" + but
			code, e.Code = whole, journal.AsPartial(e.Code)
		}
	}
	e.Out, e.Labels = nil, nil
	r.Definite = e.Definite
	r.Status, r.Err = journal.StatusFailed, &journal.SavedError{Msg: msg, Code: code, End: &e}
	if err := p.put(r); err != nil {
		return err
	}
	return p.callError(r)
}

// childTimedOut fails a call whose Timeout passed before its child ended, and
// asks for the child's cancel unless it was detached.
func (p *pass) childTimedOut(r journal.Record, flow string, detached bool, now time.Time) error {
	if !detached {
		if err := p.req.Starter.CancelChild(p.store, journal.ChildRef{Flow: flow, Key: r.Child}, p.addressOf(r)); err != nil {
			return p.halt(asStoreError(err))
		}
	}
	r.Status = journal.StatusFailed
	r.Ended = now
	r.Tries = 1
	r.Err = p.save(fmt.Errorf("%w: child %s did not end in time", ErrTimeout, r.Child))
	if err := p.put(r); err != nil {
		return err
	}
	return p.callError(r)
}

// childInfo is what a child's output was sealed with: the child's own.
func childInfo(e journal.ChildEnd) CodecInfo {
	return CodecInfo{Run: e.Ref.ID, RunKey: e.RunKey, Flow: e.Ref.Flow, Payload: journal.PayloadOutput, Labels: e.Labels}
}

func (p *pass) addressOf(r journal.Record) journal.Address {
	return journal.Address{Instance: p.run.Instance, Attempt: r.Attempt, Key: r.Key}
}

func (p *pass) spawnRequest(r journal.Record, child journal.Child, set childSettings, items []journal.SpawnItem, writer string) journal.SpawnRequest {
	return journal.SpawnRequest{
		Parent:      p.req.Run,
		Lease:       p.req.Lease,
		Address:     p.addressOf(r),
		Child:       child,
		Each:        set.each,
		Counts:      set.counts,
		Detached:    set.detach,
		Queue:       set.queue,
		Writer:      writer,
		Items:       items,
		DryRun:      p.req.DryRun,
		KeepDone:    p.run.KeepDone,
		DropSignals: p.run.DropSignals,
		KeyHash:     p.run.KeyHash,
		ParentTags:  p.run.Labels,
	}
}

// startChildren starts the children of a record still running, which is safe
// to repeat, and marks a Call's record as waiting. For a saved one it lets a
// host that runs children in this process run the ones that have not ended.
// ErrStopping: a child still runs its old attempt; nothing was halted.
func (p *pass) startChildren(r *journal.Record, req journal.SpawnRequest) error {
	if p.req.Starter == nil {
		return p.halt(fmt.Errorf("%w: %s %s on a host that starts no children", ErrUnsupported, r.Kind, r.ID))
	}
	release, err := p.enterCall()
	if err != nil {
		return err
	}
	if err := p.askStarter(r, req, release); err != nil {
		if ie := p.interrupted(); ie != nil {
			return p.halt(ie)
		}
		if errors.Is(err, journal.ErrStopping) {
			return err
		}
		// The input this code builds is not one the child's code reads. A host starts
		// these first, so nothing was started, unless it is the last item alone after a
		// reset.
		if errors.Is(err, ErrDecode) {
			return p.halt(fmt.Errorf("%w: %s: the input of child %s: %w", ErrChanged, r.Key, req.Child.Name(), err))
		}
		// Nobody started it, and no path of this code may act on that; the parts of a
		// big group before it go on.
		if errors.Is(err, journal.ErrUnsettled) {
			return p.halt(fmt.Errorf("%w: %s: %w", ErrChanged, r.Key, err))
		}
		return p.halt(asStoreError(fmt.Errorf("%s %s: %w", r.Kind, r.Key, err)))
	}
	if r.Kind == journal.KindCall && r.Status == journal.StatusRunning {
		r.Status = journal.StatusWaiting
		return p.put(*r)
	}
	return nil
}

// askStarter has the host start the children of a call, or go on with them. The call is in
// flight until release, also when the host's code ends its goroutine: a count that stays up
// would keep the pass waiting for ever.
func (p *pass) askStarter(r *journal.Record, req journal.SpawnRequest, release func()) error {
	defer release()
	if r.Status == journal.StatusRunning {
		return p.req.Starter.StartChildren(p.base, req)
	}
	if d, ok := p.req.Starter.(journal.Driver); ok {
		return d.DriveChildren(p.base, req)
	}
	return nil
}

// Group is the children one Spawn started.
type Group[Out any] struct {
	refs []RunRef
	at   journal.Address
	each bool
}

// GroupResult is how a group's children ended, in the order of the inputs.
type GroupResult[Out any] struct {
	Succeeded, Failed, Cancelled int                // how many children ended each way
	Children                     []ChildResult[Out] // one for each input; no Out with CountsOnly
}

// ChildResult is how one child ended, as its parent sees it: see [Group.Done] for
// what becomes of a child that failed.
type ChildResult[Out any] struct {
	Index  int       // of its input in the Spawn's list
	Ref    RunRef    // the child's run, with its ID; that is empty when no run was made
	Status RunStatus // done, failed or cancelled
	Out    Out       // when done
	// Err is the text of the child's failure, when failed. It is no error value, so a
	// parent that must tell a refusal from an outage lets the child return the refusal
	// as its result, or uses Call, whose error works with errors.Is and IsPermanent. It
	// names the call that failed, so it is for operators and not for customers.
	Err string
}

// Size is the number of children.
func (g Group[Out]) Size() int { return len(g.refs) }

// Child is the ref of the i-th child, to send it a signal or hand it on through a saved
// call. It names the child by Flow and Key, and its ID is empty: keep the whole ref, which
// is JSON, and not its ID. So it is not == to ChildResult.Ref, which has the ID: tell
// children apart by their index, and groups of one Select by the case that ran. Send,
// update.Ask and the methods of an engine take the ref as it is. What takes a run id alone,
// such as undo.Plan, gets it from the Ref of Engine.Info. Never rebuild the key from its
// format.
func (g Group[Out]) Child(i int) RunRef { return g.refs[i] }

// Done is the signal sent once, when every child is done, failed or cancelled. A
// failed child counts here and holds nothing back, but as a run it has not ended:
// it waits for an operator, like every failed run. It needs no Accepts. The [Timeout] of a
// wait for it stands still while the run stands changed.
//
// When the parent ends, or goes on with ContinueAsNew, a child that failed is
// cancelled with it, unless it is detached. It keeps its error, but a query for
// failed runs no longer finds it: return an error from the parent, or save what
// failed in a table of your own. To try such children again, reset the parent from
// the Spawn, with KeepDone, so that those that are done do not run again. What the
// parent does after the Spawn is made again too. A parent that waits for something
// else by then can be reset as well, it need not end first; the signals it took since are
// kept again. After a ContinueAsNew that is no longer possible, since a reset stays inside the
// current generation: a detached child that failed is then reset alone.
//
// That reset is refused when a child that would start again gave something back, or may have.
// Then undo.Run gives back the rest: see [Compensating].
func (g Group[Out]) Done() Signal[GroupResult[Out]] {
	return Signal[GroupResult[Out]]{name: g.at.GroupSignal(), internal: true, decode: func(p *pass, b []byte) (GroupResult[Out], error) {
		var e journal.GroupEnd
		if err := unmarshal(b, &e); err != nil {
			return GroupResult[Out]{}, err
		}
		out := GroupResult[Out]{
			Succeeded: e.Succeeded,
			Failed:    e.Failed,
			Cancelled: e.Cancelled,
			Children:  make([]ChildResult[Out], len(e.Children)),
		}
		for i, c := range e.Children {
			r, err := childResult[Out](p, c)
			if err != nil {
				return out, err
			}
			out.Children[i] = r
		}
		return out, nil
	}}
}

// Ended is the signal sent once per child as it ends, the earliest first, when
// the Spawn has ReportEach. Without it a wait on Ended is refused. It needs no Accepts.
//
// The flow takes at most one for each child. When an operator resets a failed child alone
// before the flow took its Ended, that one is withdrawn, and the child sends it when it
// ends again. Once the flow took it the child cannot be reset alone any more: what the
// flow heard stays true, and the parent is reset from the Spawn. The last Ended is kept
// before Done, so a [Select] over both in a loop has had every child when Done comes.
func (g Group[Out]) Ended() Signal[ChildResult[Out]] {
	s := Signal[ChildResult[Out]]{name: g.at.EndedSignal(), internal: true, decode: func(p *pass, b []byte) (ChildResult[Out], error) {
		var e journal.ChildEnd
		if err := unmarshal(b, &e); err != nil {
			return ChildResult[Out]{}, err
		}
		return childResult[Out](p, e)
	}}
	if !g.each {
		s.bad = fmt.Errorf("%w: Ended of a Spawn made without ReportEach never arrives", ErrMisuse)
	}
	return s
}

func childResult[Out any](p *pass, e journal.ChildEnd) (ChildResult[Out], error) {
	r := ChildResult[Out]{Index: e.Index, Ref: RunRef(e.Ref), Status: e.Status, Err: e.Err}
	if e.Status != StatusDone || e.Out == nil {
		return r, nil
	}
	if err := p.openAs(e.Codec, childInfo(e), e.Out, &r.Out); err != nil {
		return r, fmt.Errorf("child %d (%s): %w", e.Index, RunRef(e.Ref), err)
	}
	return r, nil
}

// Spawn starts one child run per input and does not wait: it is one saved call whatever
// their number, and Group.Done tells when all have ended. Each child is named by its own
// item, never by its place, so a list that grew or shrank before a reset keeps every other
// item's child. Two different items need different inputs: put the item's id in it. With
// no inputs nothing starts, and Done comes at once. The id may repeat in a loop: a second
// Spawn starts children of its own, also for equal inputs.
//
// Children still at work when the parent ends, or goes on with ContinueAsNew, are
// cancelled, unless Detach is given: a flow that starts a job and does not wait for it
// needs Detach. A child that failed is cancelled then too: see [Group.Done]. One that is
// cancelled gives nothing back. What a child gets from its parent is said at [Call].
//
// A flow has no call that cancels one child. To leave one behind, let its own actions ask
// whether they are still wanted, or cancel it in a [Do] with Engine.Cancel of its
// [Group.Child]. Done still waits for it, and counts it as cancelled.
func Spawn[In, Out any](ctx Ctx, id string, child Flow[In, Out], ins []In, opts ...SpawnOption) (Group[Out], error) {
	var set childSettings
	for o := range given(opts) {
		o.spawnOpt(&set)
	}
	none := Group[Out]{}
	if err := cmp.Or(child.Err(), hostkit.CheckQueue(set.queue)); err != nil {
		return none, misuse(ctx, err)
	}
	if undoes := compensates(ctx); undoes != "" { // it would count as done once its children exist, not once they undid anything
		return none, misuse(ctx, fmt.Errorf("%w: Spawn %s on a Compensating ctx, to undo %s: make each item a Call", ErrMisuse, id, undoes))
	}
	canons, list, err := canonicalList(ins)
	if err != nil {
		return none, misuse(ctx, err)
	}
	c := call{id: id, kind: journal.KindSpawn, what: set.identity(child.Name()), canon: list}
	m, err := resolveCall(ctx, c)
	if err != nil {
		return none, err
	}
	p := m.sc.p
	r, items, err := p.saveGroup(m, c, set.detach, canons) // before any child starts
	if err != nil {
		return none, err
	}
	p.noteItems(items)
	g := Group[Out]{at: p.addressOf(r), each: set.each, refs: make([]RunRef, len(items))}
	for i, it := range items {
		g.refs[i] = RunRef{Flow: child.Name(), Key: it.Key}
	}
	switch {
	case p.req.Replay && r.Status != journal.StatusDone:
		return none, p.park(m.sc)
	case p.req.Replay || r.Status == journal.StatusDone && p.groupDone(g.at):
		return g, nil
	}
	if err := p.startGroup(m.sc, &r, p.spawnRequest(r, child, set, items, writerOf[In](child.Name(), child.Version()))); err != nil {
		return none, err
	}
	if r.Status == journal.StatusDone {
		return g, nil
	}
	if r.Ended, err = p.clock(); err != nil {
		return none, err
	}
	r.Status, r.Definite = journal.StatusDone, true
	if err := p.sealOutput(&r, fmt.Appendf(nil, "%d", len(ins)), 0); err != nil {
		return none, p.halt(p.interruptedOr(err))
	}
	return g, p.put(r)
}

// canonicalList is a Spawn's inputs in canonical form, each and as one list.
func canonicalList[In any](ins []In) (canons []json.RawMessage, list []byte, err error) {
	canons = make([]json.RawMessage, len(ins))
	for i, in := range ins {
		c, err := canonical(in)
		if err != nil {
			return nil, nil, fmt.Errorf("item %d: %w", i, err)
		}
		canons[i] = c
	}
	if list, err = marshal(canons); err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrMisuse, err)
	}
	return canons, list, nil
}

// saveGroup names the children of a Spawn and saves the record of a new one as
// running. Every item is checked before that save, and that save comes before
// any child starts: a new Spawn that fails here started nothing.
func (p *pass) saveGroup(m match, c call, detached bool, canons []json.RawMessage) (journal.Record, []journal.SpawnItem, error) {
	r := m.rec
	if !m.found {
		now, err := p.clock()
		if err != nil {
			return r, nil, err
		}
		// The record keeps the inputs' fingerprint only: every pass reads it,
		// and a thousand inputs would be read each time.
		r = journal.Record{Key: m.key, ID: c.id, Kind: c.kind, Action: c.what, Status: journal.StatusRunning, Attempt: p.run.Attempt,
			InputFP: m.fp, Detached: detached, Started: now}
	}
	if m.found && r.Status == journal.StatusFailed {
		return r, nil, p.callError(r)
	}
	err := m.bad
	var items []journal.SpawnItem
	if err == nil { // one that fails names no child: the next pass does not come this far
		items, err = p.spawnItems(c.id, canons)
	}
	switch {
	case err != nil && !m.found:
		return r, nil, p.notStarted(r, err)
	case err != nil:
		return r, nil, p.halt(p.interruptedOr(err))
	case !m.found:
		if err := p.checkOwedItems(m.key, items); err != nil {
			return r, nil, p.halt(err)
		}
		if err := p.put(r); err != nil {
			return r, nil, err
		}
	}
	return r, items, nil
}

// startGroup starts the children of a saved Spawn, or parks while one still runs
// its old attempt. The signals are read after the start: a child that ended at
// once has sent its own by then.
func (p *pass) startGroup(sc *scope, r *journal.Record, req journal.SpawnRequest) error {
	switch err := p.startChildren(r, req); {
	case errors.Is(err, journal.ErrStopping):
		return p.park(sc, journal.Waiting{Kind: journal.KindSpawn, Key: r.Key})
	case err != nil:
		return err
	}
	if err := p.refreshSignals(); err != nil {
		return p.halt(err)
	}
	return nil
}

// spawnItems names each item's child: by the item's own hash, and its place
// among equal items under every Spawn of this id.
func (p *pass) spawnItems(id string, canons []json.RawMessage) ([]journal.SpawnItem, error) {
	items, hashes := make([]journal.SpawnItem, len(canons)), make([]string, len(canons))
	for i, c := range canons {
		h, err := hashUnder(p.store, p.codec, p.run.KeyHash, c)
		if err != nil {
			return nil, err
		}
		hashes[i] = h[:hashDigits]
	}
	p.mu.Lock() // counted only now that nothing can fail
	defer p.mu.Unlock()
	for i, c := range canons {
		slot := "item " + id + " " + hashes[i]
		who := spawnItemKey(p.run.Instance, id, hashes[i], p.history.equal[slot])
		p.history.equal[slot]++
		items[i] = journal.SpawnItem{Identity: who, Key: journal.WithDecline(who, p.run.Declines[who]), Input: c}
	}
	return items, nil
}

// checkOwedItems refuses a list that lacks what this run, which gives something
// back, started before.
func (p *pass) checkOwedItems(key string, items []journal.SpawnItem) error {
	asks := make([]journal.Record, len(items))
	for i, it := range items {
		asks[i] = journal.Record{Key: key, Kind: journal.KindSpawn, Request: it.Identity}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.checkOwed(key, "", asks...); err != nil {
		return fmt.Errorf("%w: %w", ErrChanged, err)
	}
	return nil
}

// noteItems notes the items a Spawn of this attempt has.
func (p *pass) noteItems(items []journal.SpawnItem) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, it := range items {
		p.history.items[it.Identity] = true
	}
}

// groupDone reports whether the group's Done was kept.
func (p *pass) groupDone(at journal.Address) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.ContainsFunc(p.history.signals, func(s keptSignal) bool { return s.rec.ID == at.GroupSignal() })
}
