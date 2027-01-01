package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// caller is the call that started a run and gets its end, as the run above has
// it now.
type caller struct {
	run   *RunState
	at    Address     // of the call
	call  *Record     // nil: a reset or a new generation closed it, so it takes no end
	group *GroupState // where the ends of the call's children land; nil: nowhere
}

// callerOf finds the call that started st. It is nil when nobody above can hear
// of it: no run started st, or the one that did is gone, also when another run has its id.
func callerOf(tx Tx, st *RunState) (*caller, error) {
	if st.Parent == nil {
		return nil, nil
	}
	run, err := tx.Run(st.Parent.Run)
	if err != nil || run == nil {
		return nil, err
	}
	at, ok := ParseAddress(st.Parent.Address)
	if !ok || !st.Parent.isIn(run.instances()) {
		return nil, nil
	}
	return &caller{run: run, at: at, call: run.openCall(at), group: run.Groups[at.Key]}, nil
}

// linkToParent writes a child into the parent record at that starts it: into the
// list of children, and into the place its end lands.
func (st *RunState) linkToParent(tx Tx, parent *RunState, at Address) error {
	parent.linkChild(st.Run, at, st.Parent)
	st.LetGo = false
	return openGroup(tx, parent, at, st.Parent)
}

// linkChild names a run as a child of the call at.
func (st *RunState) linkChild(run RunID, at Address, p *Parent) {
	l := ChildLink{Run: run, Record: at.Key, Identity: p.Identity, Detached: p.Detached}
	isSame := func(o ChildLink) bool { l.WentOn = o.WentOn; return o == l } // a link keeps its mark
	if !slices.ContainsFunc(st.Children, isSame) {
		l.WentOn = false
		st.Children = append(st.Children, l)
	}
}

// openGroup makes the place in the parent where the ends of the children of the
// call at land.
func openGroup(tx Tx, parent *RunState, at Address, p *Parent) error {
	if parent.Groups == nil {
		parent.Groups = map[string]*GroupState{}
	}
	if err := openApart(tx, parent, at, p); err != nil {
		return err
	}
	if parent.Groups[at.Key] == nil {
		parent.Groups[at.Key] = &GroupState{Size: p.Size, Each: p.Each, Counts: p.Counts}
	}
	return nil
}

// startAgain begins the next attempt of a child from its start, for a
// parent's call made again: generation 1, the first instance id, the start
// input, and every signal the ending attempt had, taken or not, in the order
// the store first kept them (with drop, only the untaken ones).
func (c *childStart) startAgain() error {
	if err := c.link(c.st); err != nil {
		return err
	}
	tx, st, req := c.tx, c.st, c.req
	version, drop, now := req.Version, req.DropSignals, req.Now
	was := st.Status // a child's end, delivered here, may change it
	why := EventLine{Msg: "cancelled: its parent starts again"}
	if err := cancelAll(tx, st, st.Instance, st.Children, why, now); err != nil {
		return err
	}
	for _, p := range st.Past { // the attempt's ended generations end with it: they left their detached children alive
		if p.Offerable {
			if err := cancelAll(tx, st, p.Instance, p.Children, why, now); err != nil {
				return err
			}
		}
	}
	if st.Status == RunRunning { // its worker is dead
		if err := st.noteDeadPass(tx, now); err != nil {
			return err
		}
	}
	raises := st.declined(st.isPlainJob()) // whatever became of the run since: a reset of its parent cancels it first
	st.moveFrom(archiveOptions{DropSignals: drop, Children: st.Children}, now)
	raise(st, raises) // the history says under which counts it ran
	st.Children = nil
	st.offerPast(drop)
	st.Attempts = append(st.Attempts, AttemptEnd{N: st.Attempt, From: FromStart, Status: was, Ended: now, Undone: st.Undone})
	st.Token++
	st.Operator, st.CancelAsked = false, false
	st.StateGeneration = StateGeneration{
		Instance:   st.FirstInstance,
		Generation: 1,
		Input:      st.StartInput,
		InputCodec: st.StartCodec,
		Writer:     st.StartWriter,
		Pin:        version,
		Version:    version,
	}
	st.StateAttempt = StateAttempt{Attempt: st.Attempt + 1, KeepDone: req.KeepDone, DropSignals: drop, TimeoutFrom: now}
	st.startFresh(now)
	return nil
}

// BodyKey is the key of a plain job's body before any decline.
func BodyKey(instance string) string { return instance + "/~body" }

// offerPast makes the signals that waits of the run's earlier generations
// took kept again; with drop they stay taken for good.
func (st *RunState) offerPast(drop bool) {
	for _, p := range st.Past {
		if !p.Offerable {
			continue
		}
		p.Offerable = false
		if drop {
			continue
		}
		var stay []*Stored
		took := map[string]Record{}
		for _, r := range p.Records {
			if r.Record.Took != "" {
				took[r.Record.Took] = r.Record
			}
		}
		for _, r := range p.Records {
			if _, internal := AddressOf(r.Record.ID); r.Record.Kind == KindSignal && !internal {
				again := r.Record
				again.Offered = again.isOfferedTo(took[again.Key])
				st.Signals = append(st.Signals, st.stored(again, nil))
				st.takeDelivery(p, again.DeliveryID)
				continue
			}
			stay = append(stay, r)
		}
		p.Records = stay
	}
	st.sortSignals()
}

func (st *RunState) sortSignals() {
	slices.SortFunc(st.Signals, func(a, b *Stored) int { return int(a.Record.Seq - b.Record.Seq) })
}

// deliverEnd sends a stopped child's end to the record that started it: a
// Call's slot, or the group, which sends Done once when every child ended.
func deliverEnd(tx Tx, st *RunState, now time.Time) error {
	if st.Parent == nil {
		return nil
	}
	if err := endApart(tx, st, now); !errors.Is(err, errNotApart) {
		return err
	}
	up, err := callerOf(tx, st)
	if err != nil || up == nil {
		return err
	}
	if st.Parent.Size == 0 {
		return up.deliverCallEnd(st, now)
	}
	return up.deliverGroupEnd(st, now)
}

// deliverCallEnd sends the end of a Call's child to the Call.
func (c *caller) deliverCallEnd(st *RunState, now time.Time) error {
	return c.run.deliver(Record{ID: c.at.EndSignal(), Output: mustJSON(st.childEnd()), DeliveryID: st.endDelivery(c.at, "end"), At: now}, now)
}

// deliverGroupEnd keeps the end of a Spawn's child in its group, and sends the
// group's Done when it was the last. With ReportEach the end is sent alone too.
func (c *caller) deliverGroupEnd(st *RunState, now time.Time) error {
	p, g, e := st.Parent, c.group, st.childEnd()
	if p.Each {
		if err := c.run.deliver(Record{ID: c.at.EndedSignal(), Output: mustJSON(e), DeliveryID: st.endDelivery(c.at, "ended"), At: now}, now); err != nil {
			return err
		}
	}
	if err := refuseLostEnds(g, p); err != nil {
		return err
	}
	if c.call == nil || g == nil || g.Sealed {
		return nil // the group closed: the end is history, as deliver kept it for ReportEach
	}
	from := st.endDelivery(c.at, "end")
	if g.From[p.Index] == from {
		return nil // the first end of an attempt stays: a cancel of a failed child changes the child, never the end it sent
	}
	if g.Ends == nil {
		g.Ends = map[int]ChildEnd{}
	}
	if g.From == nil {
		g.From = map[int]string{}
	}
	g.Ends[p.Index], g.From[p.Index] = e, from
	if len(g.Ends) < g.Size {
		return nil
	}
	return c.deliverDone(slices.Collect(maps.Values(g.Ends)), now)
}

// deliverDone closes the group and sends its Done, with the ends in any order.
func (c *caller) deliverDone(ends []ChildEnd, now time.Time) error {
	c.group.Sealed = true
	return c.run.deliver(Record{ID: c.at.GroupSignal(), Output: mustJSON(GroupOf(ends, c.group.Counts)), DeliveryID: c.at.DoneDelivery(), At: now}, now)
}

// endDelivery is the delivery id of the end that this attempt of a child sends to
// the call at. kind is "end", or "ended" for the end a ReportEach sends alone.
func (st *RunState) endDelivery(at Address, kind string) string {
	return at.deliveryFrom(kind, st.Run, st.Instance, st.Attempt)
}

// childEnd is how the run ended, as its parent gets it.
func (st *RunState) childEnd() ChildEnd {
	e := ChildEnd{Index: st.Parent.Index, Ref: ChildRef{Flow: st.Flow, ID: st.ref(), Key: st.Key}, Status: st.Status}
	ran := st
	if st.stub != nil {
		ran = st.stub.was
	}
	switch {
	case ran != nil:
		v := ran.view()
		stands := v.Stands()
		e.NoEffect = len(stands) == 0
		left := v.left(stands)
		e.NothingLeft = len(left) == 0
		if names, more := v.namesOf(v.untold(stands)); len(names) > 0 {
			some := min(len(names), mostLeft) // each level adds its own name, and none more of them
			e.Untold, e.UntoldMore = names[:some], len(names)-some+more
		}
	case st.stub.run != "": // what it did before stays, and nobody can say what that was
		e.Untold = []string{workOfGone(st.stub.run)}
	}
	if st.Parent.Size > 0 { // the call above does not say which of its items it was
		for i, name := range e.Untold {
			e.Untold[i] = ItemName(st.Parent.Identity) + "/" + name
		}
	}
	if st.Status == RunDone {
		e.Out = st.Output
		e.RunKey = st.Key
		e.Labels = st.Labels
		e.Codec = st.OutputCodec
		e.Writer = st.OutputWriter
		return e
	}
	if st.Err != nil {
		e.Err = st.Err.Msg
		e.Code = st.Err.Code
		e.Type = st.Err.Type
		e.Call = st.Err.Call
	}
	if st.stub != nil {
		e.Definite = st.stub.definite
	} else {
		e.Definite = st.isDefiniteNo(e.NoEffect)
	}
	return e
}

// isDefiniteNo reports whether a child that ended without a result is a
// definite no. Its last attempt ended on one, was refused before it began, or
// was cancelled before its worker began a pass; and nothing any attempt or
// generation of it did stands or may (View.Stands). A run below it is judged
// by the record of the call that started it: a Call's answer was judged the
// same way when it came, and a Spawn that started children counts as done.
func (st *RunState) isDefiniteNo(nothing bool) bool {
	no := st.Refused || st.BodyStarted.IsZero()
	c := st.Calls[st.Anchor]
	switch {
	case no:
	case st.Status != RunFailed:
		return false
	case st.isPlainJob():
		no = st.hasBodyDeclined()
	default:
		no = c != nil && c.Record.Declined()
	}
	return no && nothing
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err) // the types here always encode
	}
	return b
}

// markParent leaves the mark of a child that stopped as changed where its end
// would land. The mark stops the parent only while it is parked on a record
// that would take that end; any other parent gets a line on its page.
func markParent(tx Tx, st *RunState, now time.Time) error {
	up, err := callerOf(tx, st)
	if err != nil || up == nil {
		return err
	}
	why := ""
	if st.Err != nil {
		why = st.Err.Msg
	}
	if g := up.group; g != nil && up.call != nil && !g.Sealed {
		if g.Changed == nil {
			g.Changed = map[string]string{}
		}
		g.Changed[string(st.Run)] = why
	}
	if up.run.Status == RunWaiting {
		if child, text := up.run.changedChild(up.run.Waits); child != "" {
			if err := up.run.stopFor(tx, child, text, now); err != nil {
				return err
			}
			return markParent(tx, up.run, now)
		}
	}
	up.run.note(now, fmt.Sprintf("child %s stopped as changed: %s", st.Run, why))
	return nil
}

// changedChild finds a child stopped as changed whose end one of the waits
// would take: an open Call to it, its group's Done, or its Ended.
func (st *RunState) changedChild(waits []Waiting) (RunID, string) {
	for _, w := range waits {
		key := ""
		if w.Kind == KindCall {
			key = w.Key
		} else if a, ok := AddressOf(w.Signal); ok && st.openCall(a) != nil {
			key = a.Key
		}
		g := st.Groups[key]
		if key == "" || g == nil {
			continue
		}
		ids := make([]string, 0, len(g.Changed))
		for id := range g.Changed {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		if len(ids) > 0 {
			return RunID(ids[0]), g.Changed[ids[0]]
		}
	}
	return "", ""
}

// stopFor stops the run as changed because of a child it waits on. When the
// child has a question only an operator answers, this run has an answer of its
// own: a new child in that one's place.
func (st *RunState) stopFor(tx Tx, child RunID, why string, now time.Time) error {
	st.stopChanged(now, child, &SavedError{Msg: "child " + string(child) + " stopped as changed: " + why, Code: "changed"})
	c, err := tx.Run(child)
	if err != nil || c == nil || c.Err == nil {
		return err
	}
	codes := strings.Split(c.Err.Code, "+")
	if slices.Contains(codes, codeDecode) { // the parent matches it as the child does
		st.Err.Code += "+" + codeDecode
	}
	if !slices.Contains(codes, CodeUnsettled) {
		return nil
	}
	on, err := st.replacementAdvice(tx, child)
	if err != nil {
		return err
	}
	st.Err.Msg, st.Err.Code = st.Err.Msg+on, st.Err.Code+"+"+CodeUnsettled
	return nil
}

// unmark clears a child's changed mark and makes the runs above that it stopped due: the
// child was resumed, reset alone or cancelled. It is the one place where what becomes of a
// run starts another one that had stopped, so none goes on that a resume would be refused
// (freedBy).
func unmark(tx Tx, st *RunState, now time.Time) error {
	ups, held, err := st.freedBy(tx)
	if err != nil || len(ups) == 0 {
		return err
	}
	if held != nil {
		ups[0].forgetChanged(st.Run)
		ups[0].run.note(now, fmt.Sprintf("child %s stops this run no longer, and yet it does not go on: %s. Cancel this run, or ask for a resume of it, whose refusal names the other ways on",
			st.Run, whyHeld(held)))
		return nil
	}
	child := st.Run
	for _, up := range ups {
		up.forgetChanged(child)
		if up.isStoppedBy(child) {
			up.run.dueAgain(now)
		}
		child = up.run.Run
	}
	return nil
}

// whyHeld is what a refused resume says stands in its way, without the ways on.
func whyHeld(refused error) string {
	var forward *ForwardError
	if errors.As(refused, &forward) {
		return joinSome(textsOf(forward.Why), "; ")
	}
	return refused.Error()
}

// isStoppedBy reports whether the run stands changed because of that child.
func (c *caller) isStoppedBy(child RunID) bool {
	return c.run.Status == RunChanged && c.run.ChangedBy == child
}

// forgetChanged takes out the mark that the child left where its end would land.
func (c *caller) forgetChanged(child RunID) {
	if c.call != nil && c.group != nil {
		delete(c.group.Changed, string(child))
	}
}

// resume makes a failed or changed run due as it stands. A failed child's end
// is withdrawn from its parent first, and will be sent again: once the parent
// took it, only a reset of the parent helps.
func resume(tx Tx, st *RunState, now time.Time) error {
	if st.isPlainJob() { // failed or changed: a job has no saved call to continue over
		return fmt.Errorf("%w: run %s is a plain job, which has no saved call to continue over: reset it from %q", ErrMisuse, st.Run, FromBody)
	}
	if err := st.checkResume(readerOf(tx)); err != nil {
		return err
	}
	if st.Status == RunFailed {
		up, err := takeBack(tx, st)
		if err != nil {
			return err
		}
		if up == nil {
			if err := st.markWentOn(tx, now); err != nil {
				return err
			}
		} else {
			for _, kind := range []string{"end", "ended"} { // the attempt goes on, so its next end has the same id
				delete(up.run.Delivered, st.endDelivery(up.at, kind))
			}
		}
	}
	st.dueAgain(now)
	return unmark(tx, st, now)
}

// takeBack withdraws a child's end from the call that started it, before a reset
// or a resume of the child alone, or refuses when the call already took it. It
// returns the call, nil when nobody will take the end.
func takeBack(tx Tx, st *RunState) (*caller, error) {
	up, err := callerOf(tx, st)
	if err != nil || up == nil || up.run.Status == RunCancelled || up.call == nil { // or the call moved to an old attempt
		return nil, err
	}
	p, g := st.Parent, up.group
	above := startedBy{run: View{Run: up.run.Run, Records: up.run.records()}, call: *up.call, at: up.at}
	if above.tookEndOf(st.view(), g != nil && g.Sealed) {
		return nil, tookEnd(up.run.Run, st.Run, up.at.Key)
	}
	if handled, err := takeBackApart(tx, g, p); err != nil {
		return nil, err
	} else if handled {
		return up, nil
	}
	signal, from := up.at.EndSignal(), st.endDelivery(up.at, "end")
	if p.Size > 0 {
		signal, from = up.at.EndedSignal(), st.endDelivery(up.at, "ended")
	}
	up.run.Signals = slices.DeleteFunc(up.run.Signals, func(s *Stored) bool { // its delivery id stays recorded
		return s.Record.ID == signal && s.Record.DeliveryID == from
	})
	if g != nil {
		delete(g.Ends, p.Index)
		delete(g.From, p.Index)
	}
	return up, nil
}
