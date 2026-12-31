package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// linkToParent writes a child into the parent record that starts it: into the
// list of children, and into the place its end lands.
func linkToParent(tx Tx, child *RunState) error {
	p := child.Parent
	parent, err := callingParent(tx, p)
	if err != nil {
		return err
	}
	parent.linkChild(child.Run, p)
	child.LetGo = false
	return openGroup(tx, parent, p)
}

// linkChild names a run as a child of the call at p.
func (st *RunState) linkChild(run RunID, p *Parent) {
	a, _ := ParseAddress(p.Address)
	if l := (ChildLink{Run: run, Record: a.Key, Identity: p.Identity, Detached: p.Detached}); !slices.Contains(st.Children, l) {
		st.Children = append(st.Children, l)
	}
}

// openGroup makes the place in the parent where the ends of the call's
// children land.
func openGroup(tx Tx, parent *RunState, p *Parent) error {
	a, _ := ParseAddress(p.Address)
	if parent.Groups == nil {
		parent.Groups = map[string]*GroupState{}
	}
	if err := openApart(tx, parent, a, p); err != nil {
		return err
	}
	if parent.Groups[a.Key] == nil {
		parent.Groups[a.Key] = &GroupState{Size: p.Size, Each: p.Each, Counts: p.Counts}
	}
	return nil
}

// callingParent is the parent of a child that starts. It is ErrLeaseLost when the
// parent no longer holds the call that starts the child.
func callingParent(tx Tx, p *Parent) (*RunState, error) {
	parent, err := find(tx, p.Run)
	if err != nil {
		return nil, err
	}
	if a, ok := ParseAddress(p.Address); !ok || parent.openCall(a) == nil {
		return nil, fmt.Errorf("%w: the parent's call %s is no longer current", ErrLeaseLost, p.Address)
	}
	return parent, nil
}

// startAgain begins the next attempt of a child from its start, for a
// parent's call made again: generation 1, the first instance id, the start
// input, and every signal the ending attempt had, taken or not, in the order
// the store first kept them (with drop, only the untaken ones).
func startAgain(tx Tx, st *RunState, req BeginRequest) error {
	parent, version, drop, now := req.Parent, req.Version, req.DropSignals, req.Now
	old := st.Parent
	st.Parent = parent
	if err := linkToParent(tx, st); err != nil {
		st.Parent = old
		return err
	}
	was := st.Status // a child's end, delivered here, may change it
	why := EventLine{Msg: "cancelled: its parent starts again"}
	if err := cancelChildren(tx, st, st.Instance, st.Children, true, why, now); err != nil {
		return err
	}
	for _, p := range st.Past { // the attempt's ended generations end with it: they left their detached children alive
		if p.Offerable {
			if err := cancelChildren(tx, st, p.Instance, p.Children, true, why, now); err != nil {
				return err
			}
		}
	}
	if st.Status == RunRunning { // its worker is dead
		st.noteDeadPass(now)
	}
	raises := st.declined(0)
	if st.isPlainJob() && st.hasBodyDeclined() { // whatever became of the run since: a reset of its parent cancels it first
		raises = append(raises, BodyKey(st.Instance))
	}
	st.moveFrom(0, drop, false, st.Children, now)
	raise(st, raises) // the history says under which counts it ran
	st.Children = nil
	st.offerPast(drop)
	st.Attempts = append(st.Attempts, AttemptEnd{N: st.Attempt, From: FromStart, Status: was, Ended: now})
	st.Attempt++
	st.Token++
	st.Operator = false
	st.Generation, st.Instance, st.Input, st.Writer = 1, st.FirstInstance, st.StartInput, st.StartWriter
	st.InputCodec = st.StartCodec
	st.Pin, st.Version, st.PrevPin = version, version, 0
	st.KeepDone, st.DropSignals, st.CancelAsked, st.TimeoutFrom = req.KeepDone, drop, false, now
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
		for _, r := range p.Records {
			if _, internal := AddressOf(r.Record.ID); r.Record.Kind == KindSignal && !internal {
				again := r.Record
				again.Offered = true // a wait took it in time once: it passes every SinceReached
				st.Signals = append(st.Signals, st.stored(again, nil))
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
	p := st.Parent
	if p == nil {
		return nil
	}
	a, ok := ParseAddress(p.Address)
	what := func(kind string) string { return a.deliveryFrom(kind, st.Run, st.Instance, st.Attempt) }
	if ok {
		if err := endApart(tx, st, a, st.childEnd(), what("end"), now); !errors.Is(err, errNotApart) {
			return err
		}
	}
	parent, err := tx.Run(p.Run)
	if err != nil || parent == nil {
		return err
	}
	if !ok {
		return nil
	}
	e := st.childEnd()
	if p.Size == 0 {
		return parent.deliver(Record{ID: a.EndSignal(), Output: mustJSON(e), DeliveryID: what("end"), At: now})
	}
	if p.Each {
		if err := parent.deliver(Record{ID: a.EndedSignal(), Output: mustJSON(e), DeliveryID: what("ended"), At: now}); err != nil {
			return err
		}
	}
	g := parent.Groups[a.Key]
	if err := refuseLostEnds(g, p); err != nil {
		return err
	}
	if parent.openCall(a) == nil || g == nil || g.Sealed {
		return nil // the group closed: the end is history, as deliver kept it for ReportEach
	}
	from := what("end")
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
	ends := make([]ChildEnd, 0, len(g.Ends))
	for _, x := range g.Ends {
		ends = append(ends, x)
	}
	g.Sealed = true
	return parent.deliver(Record{ID: a.GroupSignal(), Output: mustJSON(GroupOf(ends, g.Counts)), DeliveryID: a.DoneDelivery(), At: now})
}

// childEnd is how the run ended, as its parent gets it.
func (st *RunState) childEnd() ChildEnd {
	e := ChildEnd{Index: st.Parent.Index, Ref: ChildRef{Flow: st.Flow, ID: st.ref(), Key: st.Key}, Status: st.Status}
	if st.stub == nil {
		e.NoEffect = len(st.view().Stands()) == 0
	}
	if st.Status == RunDone {
		e.Out, e.RunKey, e.Labels, e.Codec, e.Writer = st.Output, st.Key, st.Labels, st.OutputCodec, st.OutputWriter
		return e
	}
	if st.Err != nil {
		e.Err, e.Code, e.Type, e.Call = st.Err.Msg, st.Err.Code, st.Err.Type, st.Err.Call
	}
	if st.stub != nil {
		e.Definite = st.stub.definite
	} else {
		e.Definite = st.isDefiniteNo(e.NoEffect)
	}
	return e
}

// isDefiniteNo reports whether a child that ended without a result is a
// definite no (design 4.7): its last attempt ended on one, was refused before
// it began, or was cancelled before its worker began a pass, and nothing any
// attempt or generation of it did stands or may (View.Stands). A run below it
// is judged by the record of the call that started it: a Call's answer was
// judged the same way when it came, and a Spawn that started children counts as
// done.
func (st *RunState) isDefiniteNo(nothing bool) bool {
	no := st.Refused || st.BodyStarted.IsZero()
	switch c := st.Calls[st.Anchor]; {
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
	p := st.Parent
	if p == nil {
		return nil
	}
	parent, err := tx.Run(p.Run)
	if err != nil || parent == nil {
		return err
	}
	a, ok := ParseAddress(p.Address)
	if !ok {
		return nil
	}
	why := ""
	if st.Err != nil {
		why = st.Err.Msg
	}
	if g := parent.Groups[a.Key]; g != nil && parent.openCall(a) != nil && !g.Sealed {
		if g.Changed == nil {
			g.Changed = map[string]string{}
		}
		g.Changed[string(st.Run)] = why
	}
	if parent.Status == RunWaiting {
		if child, text := parent.changedChild(parent.Waits); child != "" {
			if err := parent.stopFor(tx, child, text, now); err != nil {
				return err
			}
			return markParent(tx, parent, now)
		}
	}
	parent.note(now, fmt.Sprintf("child %s stopped as changed: %s", st.Run, why))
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
	st.Status, st.ChangedAt, st.ChangedBy, st.Waits, st.DueAt = RunChanged, now, child, nil, time.Time{}
	st.Err = &SavedError{Msg: "child " + string(child) + " stopped as changed: " + why, Code: "changed"}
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

// unmark clears a child's changed mark and makes the parent it stopped due:
// the child was resumed, reset alone or cancelled.
func unmark(tx Tx, st *RunState, now time.Time) error {
	p := st.Parent
	if p == nil {
		return nil
	}
	parent, err := tx.Run(p.Run)
	if err != nil || parent == nil {
		return err
	}
	if a, ok := ParseAddress(p.Address); ok && parent.openCall(a) != nil {
		if g := parent.Groups[a.Key]; g != nil {
			delete(g.Changed, string(st.Run))
		}
	}
	if parent.Status == RunChanged && parent.ChangedBy == st.Run {
		parent.Status, parent.DueAt, parent.Err, parent.ChangedBy, parent.TimeoutFrom = RunQueued, now, nil, "", now
		parent.restartClocks(now)
		return unmark(tx, parent, now) // the parent may have stopped its own parent
	}
	return nil
}

// resume makes a failed or changed run due as it stands. A failed child's end
// is withdrawn from its parent first, and will be sent again: once the parent
// took it, only a reset of the parent helps.
func resume(tx Tx, st *RunState, now time.Time) error {
	if st.isPlainJob() { // failed or changed: a job has no saved call to continue over (4.7)
		return fmt.Errorf("%w: run %s is a plain job, which has no saved call to continue over: reset it from %q", ErrMisuse, st.Run, FromBody)
	}
	if err := st.checkResume(readerOf(tx)); err != nil {
		return err
	}
	if st.Status == RunFailed {
		parent, err := takeBack(tx, st)
		if err != nil {
			return err
		}
		if parent != nil {
			a, _ := ParseAddress(st.Parent.Address)
			for _, kind := range []string{"end", "ended"} { // the attempt goes on, so its next end has the same id
				delete(parent.Delivered, a.deliveryFrom(kind, st.Run, st.Instance, st.Attempt))
			}
		}
	}
	st.Status, st.DueAt, st.Err, st.Anchor, st.ChangedBy, st.TimeoutFrom = RunQueued, now, nil, "", "", now
	st.restartClocks(now)
	return unmark(tx, st, now)
}

// restartClocks moves the deadline of each open Call on by the time the run
// stood changed: nothing could run then, so no timeout ran either.
func (st *RunState) restartClocks(now time.Time) {
	since := st.ChangedAt
	st.ChangedAt = time.Time{}
	stood := now.Sub(since)
	if since.IsZero() || stood <= 0 {
		return
	}
	for k, c := range st.Calls {
		if r := c.Record; r.Kind == KindCall && !r.Finished() && !r.WakeAt.IsZero() {
			r.WakeAt = r.WakeAt.Add(stood)
			st.Calls[k] = st.stored(r, c.Input)
		}
	}
}

// takeBack withdraws a child's end from its parent before a reset of the
// child alone, or refuses when the parent already took it. It returns the
// parent, nil when nobody will take the end.
func takeBack(tx Tx, st *RunState) (*RunState, error) {
	p := st.Parent
	if p == nil {
		return nil, nil
	}
	parent, err := tx.Run(p.Run)
	if err != nil || parent == nil || parent.Status == RunCancelled {
		return nil, err
	}
	a, ok := ParseAddress(p.Address)
	rec := parent.openCall(a)
	if !ok || rec == nil {
		return nil, nil // the call moved to an old attempt: nobody will take the end
	}
	refuse := func() error {
		return fmt.Errorf("%w: run %s took the end of child %s at %s: reset the parent from %s instead", ErrMisuse, parent.Run, st.Run, a.Key, a.Key)
	}
	g := parent.Groups[a.Key]
	if handled, closed, err := takeBackApart(tx, g, p); handled {
		if err != nil {
			return nil, err
		}
		if closed {
			return nil, refuse()
		}
		return parent, nil
	}
	signal := a.EndSignal()
	if p.Size > 0 {
		signal = a.EndedSignal()
		if g != nil && g.Sealed {
			return nil, refuse()
		}
	} else if rec.Finished() {
		return nil, refuse()
	}
	from := a.deliveryFrom(map[bool]string{true: "end", false: "ended"}[p.Size == 0], st.Run, st.Instance, st.Attempt)
	at := slices.IndexFunc(parent.Signals, func(s *Stored) bool { return s.Record.ID == signal && s.Record.DeliveryID == from })
	if at >= 0 {
		if parent.takerOf(parent.Signals[at].Record.Key) != nil {
			return nil, refuse()
		}
		parent.Signals = slices.Delete(parent.Signals, at, at+1) // its delivery id stays recorded
	}
	if g != nil {
		delete(g.Ends, p.Index)
		delete(g.From, p.Index)
	}
	return parent, nil
}
