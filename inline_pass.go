package workflow

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow/internal/hostkit"
	"github.com/ubgo/workflow/journal"
)

// The notices of RunInline. They are built from what the store answered, never
// from what a pass asked for or a later read, and told once no lease is held,
// so an Observer that panics changes no run: its panic is raised after every
// notice has reached every Observer.

// observe is the run's Observers as one, or nil: each gets every notice, its
// own copy, and the first panic is raised after the last.
func (r *inlineRun) observe() Observer {
	if len(r.observers) == 0 {
		return nil
	}
	return func(o Observed) { r.notifyAll([]Observed{o}) }
}

func (r *inlineRun) emit(o Observed) { r.notifyAll([]Observed{o}) }

// notifyAll hands each notice to each Observer, then raises the first panic.
func (r *inlineRun) notifyAll(ns []Observed) {
	var first any
	for _, o := range ns {
		for _, f := range r.observers { // each its own copy, so one cannot change what the next sees
			c := o
			c.Record = cloneRecord(o.Record)
			if v := panicIn(func() { f(c) }); v != nil && first == nil {
				first = v
			}
		}
	}
	if first != nil {
		panic(first)
	}
}

// panicIn runs fn and answers what it panicked with, nil when it did not.
func panicIn(fn func()) (v any) {
	defer func() { v = recover() }()
	fn()
	return nil
}

// notifyChanges tells of the runs a write changed that no pass speaks for.
func (r *inlineRun) notifyChanges(changes []journal.Change) {
	r.notifyAll(changeNotices(changes, "", r.codes))
}

// changeNotices are one notice for each change but own's.
func changeNotices(changes []journal.Change, own RunID, codes *ErrorCodes) []Observed {
	var out []Observed
	for _, c := range changes {
		if c.Run != own {
			out = append(out, withError(Observed{
				Run:        c.Run,
				Flow:       c.Flow,
				Version:    c.Version,
				Instance:   c.Instance,
				Generation: c.Generation,
				Attempt:    c.Attempt,
				Status:     c.Status,
			}, c.Err, codes))
		}
	}
	return out
}

// withError sets a notice's error in its saved form, which never quotes a
// payload, with its call and codes.
func withError(o Observed, saved *journal.SavedError, codes *ErrorCodes) Observed {
	o.Err = errorFromSaved(codes, o.Status, saved)
	o.Call, o.Code = callAndCode(codes, o.Err)
	return o
}

// passNotice is what the notices of one pass are built from.
type passNotice struct {
	d       Definition
	run     RunID
	at      journal.Begun // as the pass began it
	pass    string        // the pass's own id, on every notice it sends
	started bool          // the running notice was due: an end must follow
	changes []journal.Change
	left    journal.PassLeft
	asked   RunStatus // with left settled: used only when a store answers no change of the run
	saved   *journal.SavedError
}

// withStatus is a notice of the pass with a status.
func (t *passNotice) withStatus(s RunStatus, saved *journal.SavedError, codes *ErrorCodes) Observed {
	return withError(Observed{
		Run:        t.run,
		Pass:       t.pass,
		Flow:       t.d.Name(),
		Version:    t.d.Version(),
		Instance:   t.at.Instance,
		Generation: t.at.Generation,
		Attempt:    t.at.Attempt,
		Status:     s,
	}, saved, codes)
}

// notices are the pass's end, after its continued notice when it continued as
// new, then every other run its write changed. The end has the status the
// store wrote; a give-back that ended a run asked to cancel is such an end too.
func (t *passNotice) notices(codes *ErrorCodes) []Observed {
	var out []Observed
	c, wrote := journal.ChangeOf(t.changes, t.run)
	switch {
	case !t.started:
	case wrote && (t.left == journal.PassSettled || c.Status == StatusCancelled):
		end := t.withStatus(c.Status, c.Err, codes)
		if c.Next != "" {
			going := t.withStatus(journal.RunContinued, nil, codes)
			going.Next = c.Next
			out = append(out, going)
			end.Instance, end.Generation = c.Next, c.Generation+1
		}
		end.Left = journal.PassSettled
		out = append(out, end)
	case t.left == journal.PassSettled:
		end := t.withStatus(t.asked, t.saved, codes)
		end.Left = t.left
		out = append(out, end)
	default:
		out = append(out, Observed{
			Run:        t.run,
			Pass:       t.pass,
			Flow:       t.d.Name(),
			Version:    t.d.Version(),
			Instance:   t.at.Instance,
			Generation: t.at.Generation,
			Attempt:    t.at.Attempt,
			Left:       t.left,
		})
	}
	return append(out, changeNotices(t.changes, t.run, codes)...)
}

// pass runs one pass, under the run's own deadline and its parents'.
func (r *inlineRun) pass(ctx context.Context, d Definition, req journal.BeginRequest, b journal.Begun, pid string, by deadline) journal.PassResult {
	cause := errParentTimeout
	if limit := d.definition().timeout; limit > 0 {
		if own := b.TimeoutFrom.Add(limit); by.kill.IsZero() || own.Before(by.kill) {
			by.kill, cause = own, errRunTimeout
		}
		by.wait = earlier(by.wait, by.kill)
	}
	base, cancel := context.WithCancelCause(context.WithValue(ctx, deadlineKey{}, by))
	defer cancel(nil)
	if !by.kill.IsZero() {
		left := by.kill.Sub(r.clock.Now())
		if left <= 0 {
			return journal.PassResult{End: journal.PassCancelled, Err: cause, Saved: r.codes.save(cause)}
		}
		t := r.clock.NewTimer(left)
		defer t.Stop()
		go func() {
			select {
			case <-t.C():
				cancel(cause)
			case <-base.Done():
			}
		}()
	}
	return d.Pass(base, journal.PassRequest{
		Run:             req.Run,
		Pass:            pid,
		Lease:           b.Lease,
		Journal:         r.store,
		Begun:           b,
		Now:             r.clock.Now(),
		Clock:           func(context.Context) (time.Time, error) { return r.clock.Now(), nil },
		Grace:           r.grace,
		Codes:           r.codes,
		Codec:           r.codec,
		Starter:         r,
		DryRun:          r.dry,
		CheckGoroutines: inTest(),
		Observe:         r.observe(),
		Hooks:           r.hooksOf(),
	})
}

// hooksOf gives a pass the host's hooks, each wrapped so that its panic is
// kept for RunInline to raise once the run is settled: hooks are watch-only,
// so the panic changes no outcome (a Before that panicked leaves the ctx as it
// got it).
func (r *inlineRun) hooksOf() []Hooks {
	return watchHooks(r.hooks, func(_ string, _ CallInfo, v any) { r.hookBug.CompareAndSwap(nil, &v) })
}

// onePass runs one leased pass. On success b holds the run as the pass left
// it. Its notices are built in one place from what the store answered, and
// told once the lease is given back (passNotice, below).
func (r *inlineRun) onePass(ctx context.Context, d Definition, req journal.BeginRequest, b *journal.Begun, by deadline) (journal.View, error) {
	run := req.Run
	t := passNotice{d: d, run: run, at: *b, pass: journal.NewPassID(), left: journal.PassGaveBack}
	defer func() {
		if v := recover(); v != nil { // the running notice or host code panicked: the run was given back
			_ = panicIn(func() { r.notifyAll(t.notices(r.codes)) }) // an Observer that panics again: the panic to raise is the first
			panic(v)
		}
		r.notifyAll(t.notices(r.codes))
	}()
	var res journal.PassResult
	var ran bodyRan
	err := r.underLease(ctx, run, b.Lease, &ran, &t.changes, func() error {
		r.notifyChanges(b.Changes) // what the Begin changed: under the guard, so a panic in an Observer gives the run back
		t.started = true
		r.emit(t.withStatus(StatusRunning, nil, r.codes))
		ran = bodyRan{began: true, unsure: true} // until the pass says otherwise
		res = r.pass(ctx, d, req, *b, t.pass, by)
		ran = bodyRan{began: res.Began, unsure: res.BodyUnsure, keyed: res.BodyKeyed}
		set := res.Settlement(run, r.clock.Now())
		if set.Continue != nil {
			set.Continue.Target, set.Continue.ContinueFrom = d.Version(), d.ContinueFrom()
		}
		var err error
		if t.changes, err = r.store.Settle(context.WithoutCancel(ctx), b.Lease, set); err == nil && !set.Abandon {
			t.left, t.asked, t.saved = journal.PassSettled, set.Status, set.Err
		}
		return err
	})
	if res.End == journal.PassLost {
		if ctx.Err() != nil {
			t.left = journal.PassStopped
		}
		return journal.View{}, r.givenBackError(ctx, res)
	}
	if err != nil {
		t.left = failedSettleState(err)
		return journal.View{}, err
	}
	v, err := r.store.View(ctx, run)
	if err != nil {
		return journal.View{}, cutOff(ctx, err)
	}
	b.Status = v.Status
	b.Output = v.Output
	b.OutputCodec = v.OutputCodec
	b.Err = v.Err
	b.Instance = v.Instance
	b.Generation = v.Generation
	b.Attempt = v.Attempt
	return v, nil
}

// failedSettleState is how a pass whose ending write failed ended.
func failedSettleState(err error) journal.PassLeft {
	if errors.Is(err, journal.ErrLeaseLost) {
		return journal.PassLeaseLost
	}
	return journal.PassSettleFailed
}

// givenBackError is what a pass that was given back returns: a hook's panic goes on up
// (the run is given back first), a stopped ctx its cause, else the pass's error.
func (r *inlineRun) givenBackError(ctx context.Context, res journal.PassResult) error {
	if hp, ok := res.Err.(hookPanic); ok {
		panic(hp.v)
	}
	if ctx.Err() != nil {
		return causeOf(ctx)
	}
	return res.Err
}

// bodyRan is what a pass that ends early says of its body: that it began, and
// of a plain job's, that no later answer speaks for it (Settlement.BodyUnsure)
// or that it read its key.
type bodyRan struct{ began, unsure, keyed bool }

// underLease runs fn, which ends with the write that ends lease (a Settle, or a
// Reset). When fn does not get there (host code panicked: an Observer, the
// clock, the store) or that write failed, the run is given back first and the
// panic or error goes on, so host code never leaves a run held (hook.go). gave,
// when not nil, gets what that give-back changed, and ran says what a body did;
// nil: the lease is an operator's, which runs none.
func (r *inlineRun) underLease(ctx context.Context, run RunID, lease journal.Lease, ran *bodyRan, gave *[]journal.Change, fn func() error) error {
	ended := false
	defer func() {
		if ended {
			return
		}
		v := recover()
		func() {
			set := journal.Settlement{Run: run, Abandon: true}
			if ran != nil {
				set.BodyUnsure, set.BodyKeyed, set.Unbegun = ran.unsure, ran.keyed, !ran.began
			}
			defer func() { _ = recover() }() // a store that panicked may panic again: the panic to raise is the first
			cs, err := r.store.Settle(context.WithoutCancel(ctx), lease, set)
			if err == nil && gave != nil {
				*gave = cs
			}
		}()
		if v != nil {
			panic(v)
		}
	}()
	err := fn()
	ended = err == nil
	return err
}

// StartChildren implements journal.Starter: each child runs here, one after
// another, and the store delivers its end to the parent. A child that parks
// has not ended, so the parent parks on it too.
func (r *inlineRun) StartChildren(ctx context.Context, req journal.SpawnRequest) error {
	d, ok := req.Child.(Definition)
	if !ok {
		return fmt.Errorf("%w: child %s is not a flow", ErrMisuse, req.Child.Name())
	}
	if len(req.Items) == 0 {
		_, err := r.store.Deliver(ctx, req.Parent, journal.Record{
			ID:         req.Address.GroupSignal(),
			Output:     []byte(`{"Children":[]}`),
			DeliveryID: req.Address.DoneDelivery(),
			At:         r.clock.Now(),
		})
		return err
	}
	order, unfit := r.unfitFirst(d, req)
	return r.driveItems(ctx, d, req, order, unfit)
}

// unfitFirst is the order the items start in, those whose input the child cannot
// read before the others, and why it cannot: the store refuses to start one, and
// then no body of the group may have run. The last item stays last after a reset,
// when the store tells with it what stands of the attempt before, as on the engine.
func (r *inlineRun) unfitFirst(d Definition, req journal.SpawnRequest) (order []int, unfit map[int]*journal.SavedError) {
	unfit = map[int]*journal.SavedError{}
	var fit []int
	for i, it := range req.Items {
		err := d.CheckInput(it.Input)
		if err != nil {
			unfit[i] = saveError(r.codes, err)
		}
		if err != nil && (i < len(req.Items)-1 || req.Address.Attempt == 1) {
			order = append(order, i)
		} else {
			fit = append(fit, i)
		}
	}
	return append(order, fit...), unfit
}

// driveItems runs the children of a group, one after another, in this order.
func (r *inlineRun) driveItems(ctx context.Context, d Definition, req journal.SpawnRequest, order []int, unfit map[int]*journal.SavedError) error {
	by, _ := ctx.Value(deadlineKey{}).(deadline)
	by.wait, by.kill = earlier(by.wait, req.Until), earlier(by.kill, req.Until)
	if req.Detached { // no end of its parent stops it
		by.kill, ctx = time.Time{}, r.caller
	}
	for _, i := range order {
		it, size := req.Items[i], len(req.Items)
		var refused *journal.SavedError
		if _, err := d.LimitKeys(it.Input); hostkit.IsLimitKeyError(err) { // the child's own flow says no, as on the engine
			refused = saveError(r.codes, err)
		}
		if req.Call {
			size = 0
		}
		begin := journal.BeginRequest{
			Run:         inlineChildID(req.Child.Name(), it.Key),
			Key:         it.Key,
			Dry:         r.dry,
			Input:       it.Input,
			Writer:      req.Writer,
			Labels:      req.ParentTags,
			ParentLease: req.Lease,
			LeaseOver:   true, // its passes end with this process, so one it finds running is dead
			KeepDone:    req.KeepDone,
			DropSignals: req.DropSignals,
			Unfit:       unfit[i],
			Refused:     refused,
			Parent: &journal.Parent{
				Run:      req.Parent,
				Address:  req.Address.String(),
				Identity: it.Identity,
				Index:    i,
				Size:     size,
				Each:     req.Each,
				Counts:   req.Counts,
				Detached: req.Detached,
			},
		}
		if err := r.complete(ctx, &begin, d); err != nil {
			return err
		}
		if _, err := r.drive(ctx, d, begin, by); err != nil {
			return err
		}
	}
	return nil
}

// DriveChildren implements journal.Driver: nothing else runs a parked child
// here, so each pass of the parent gives it a turn.
func (r *inlineRun) DriveChildren(ctx context.Context, req journal.SpawnRequest) error {
	if len(req.Items) == 0 {
		return nil
	}
	d, ok := req.Child.(Definition)
	if !ok {
		return fmt.Errorf("%w: child %s is not a flow", ErrMisuse, req.Child.Name())
	}
	order := make([]int, len(req.Items))
	for i := range order {
		order[i] = i
	}
	return r.driveItems(ctx, d, req, order, nil) // each was started, so none is asked for its input
}

// CancelChild implements journal.Starter.
func (r *inlineRun) CancelChild(ctx context.Context, child journal.ChildRef, call journal.Address) error {
	id := inlineChildID(child.Flow, child.Key)
	b, err := r.store.Begin(ctx, journal.BeginRequest{Run: id, Operator: true, Now: r.clock.Now()})
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	told := b.Changes
	err = r.underLease(ctx, id, b.Lease, nil, nil, func() error {
		v, err := r.store.View(ctx, id)
		if err != nil {
			return err
		}
		set := journal.Settlement{Run: id, Status: StatusCancelled, Now: r.clock.Now()}
		set.Abandon = b.Status.Ended() || !v.Parent.Answers(call)
		changes, err := r.store.Settle(ctx, b.Lease, set)
		told = append(told, changes...)
		return err
	})
	r.notifyChanges(told)
	return err
}
