package journal

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// UndoMark says that an undo of the run began, so that what was given back is not built on
// again. Package undo writes it before it gives anything back (BeginRequest.Undone). It
// belongs to one attempt: the next one has none.
type UndoMark struct {
	// Whole: the undo was asked for this run, with every run below it.
	Whole bool `json:"whole,omitempty"`
	// Calls are the identities (Record.Request, ChildLink.Identity, BodyKey) of the calls
	// that it gives back, or that lead to a run where it gives something back.
	Calls []string `json:"calls,omitempty"`
}

// UndoBegan reports whether an undo of the run began, in whichever attempt. What came of it
// undo.Plan says.
func (v View) UndoBegan() bool {
	return v.Undone != nil || slices.ContainsFunc(v.Attempts, func(a AttemptEnd) bool { return a.Undone != nil })
}

// undoBegan reports whether an undo that was to give back the call with this identity, made
// in this attempt, began: in the attempt itself or in a later one.
func (v View) undoBegan(identity string, attempt int) bool {
	names := func(m *UndoMark) bool { return m != nil && slices.Contains(m.Calls, identity) }
	return identity != "" && (names(v.Undone) || slices.ContainsFunc(v.Attempts, func(a AttemptEnd) bool { return a.N >= attempt && names(a.Undone) }))
}

// clone is a copy that shares nothing with m.
func (m *UndoMark) clone() *UndoMark {
	if m == nil {
		return nil
	}
	return &UndoMark{Whole: m.Whole, Calls: slices.Clone(m.Calls)}
}

// markUndone adds the mark of one more undo to the run, which no pass may hold: what is
// under way could still build on what is given back. A mark is never taken out here, since
// two undos may be at work at once.
func (st *RunState) markUndone(more *UndoMark) error {
	if !st.Status.Stopped() {
		return fmt.Errorf("%w: run %s is %s: only a run that stopped is marked as undone", ErrLeaseLost, st.Run, st.Status)
	}
	if st.Undone == nil {
		st.Undone = &UndoMark{}
	}
	st.Undone.Whole = st.Undone.Whole || more.Whole
	st.Undone.Calls = union(st.Undone.Calls, more.Calls)
	return nil
}

// forgetUndoneAbove takes the call that leads to st, which was started anew alone, out of
// the marks of the runs above. It stops at the first run that still has one: another undo
// gave something back below it. A marked run is at no work, so no lease is broken by this.
func (st *RunState) forgetUndoneAbove(tx Tx) error {
	for child := st; ; {
		up, err := callerOf(tx, child)
		if err != nil || up == nil || up.run.Undone == nil {
			return err
		}
		mark := up.run.Undone
		mark.Calls = slices.DeleteFunc(mark.Calls, func(id string) bool { return id == child.Parent.Identity })
		if mark.Whole || len(mark.Calls) > 0 {
			return nil
		}
		up.run.Undone, child = nil, up.run
	}
}

// freedBy are the calls above st whose runs go on when st stops them no longer, the nearest
// first, and the one after them, which st did not stop. undone is a run above, the highest,
// that an undo touched so that none of them may go on: one of them has a mark, or a run above
// has it with all below it. The call that leads to st counts too, unlike in
// refuseUndoneAbove: a cancel makes nothing anew, and a reset took it out of the marks before
// it asks (forgetUndoneAbove).
func (st *RunState) freedBy(tx Tx) (ups []*caller, undone RunID, err error) {
	goesOn := true
	for child := st; ; {
		up, err := callerOf(tx, child)
		if err != nil || up == nil {
			return ups, undone, err
		}
		if goesOn {
			ups, goesOn = append(ups, up), up.isStoppedBy(child.Run)
			if !goesOn && len(ups) == 1 { // no run goes on by this
				return ups, "", nil
			}
		}
		if m := up.run.Undone; m != nil && (m.Whole || goesOn) {
			undone = up.run.Run
		}
		child = up.run
	}
}

// refuseUndoneAbove refuses to start v again alone when it would build on what an undo gave
// back above it: a run above was undone with all below it, or would go on by this over
// another call that was given back (unmark).
func (v View) refuseUndoneAbove(read ReadRun) error {
	top, freed := v, v.Status == RunChanged
	var why []Blocker
	for child := v; child.Parent != nil && read != nil; {
		up, err := child.Above(read)
		if errors.Is(err, ErrNotFound) {
			break
		}
		if err != nil {
			return err
		}
		freed = freed && up.Status == RunChanged
		if m := up.Undone; m != nil {
			others := slices.DeleteFunc(slices.Clone(m.Calls), func(id string) bool { return id == child.Parent.Identity })
			switch {
			case m.Whole:
				why = append(why, Blocker{
					Text: fmt.Sprintf("an undo of run %s, above this one, began, and may have given back what the two did", up.Run),
					Runs: []RunID{up.Run},
				})
			case freed && len(others) > 0:
				why = append(why, Blocker{
					Text: fmt.Sprintf("run %s, above this one, would go on by this, and an undo may have given back %s of it", up.Run, up.undoneCalls(others)),
					Runs: []RunID{up.Run},
				})
			}
		}
		child, top = up, up
	}
	return v.refuseUndone(top.Run, why, nil)
}

// refuseUndone is the refusal for the undos in why, nil when there is none. The effects are
// not listed: the journal knows that an undo began, and not what it came to.
func (v View) refuseUndone(top RunID, why []Blocker, again *ResetRequest) error {
	if len(why) == 0 {
		return nil
	}
	var ways []Way
	if again != nil {
		ways = append(ways, newResetWay(*again, "makes what was given back anew, under new keys: see first that the undo ended, or it stands twice"))
	}
	text, runs := "call undo.Run once more, which finishes the undo, also one that stopped before it gave anything back, and start a new run", []RunID(nil)
	if top != v.Run {
		text, runs = text+" in the place of run "+string(top), []RunID{top}
	}
	ways = append(ways, Way{NewRun: true, Text: text, Runs: runs})
	return &ForwardError{Run: v.Run, Why: why, Top: top, Ways: ways, is: ErrMisuse}
}

// checkResumeUndone refuses to let a run go on over calls that an undo gave back.
func (v View) checkResumeUndone(read ReadRun) error {
	if v.Undone == nil {
		return v.refuseUndoneAbove(read)
	}
	top, err := v.top(read)
	if err != nil {
		return err
	}
	why := Blocker{Text: "an undo of this run began, and may have given back " + v.undoneCalls(v.Undone.Calls) + ", which a resume would build on"}
	return v.refuseUndone(top.Run, []Blocker{why}, nil)
}

// checkUndone refuses a reset that would build on what an undo gave back: a marked call
// that stays, or that goes out again under the key it had, which a provider answers with
// what was given back since. NextKey makes it anew.
func (p *planner) checkUndone() error {
	v := p.view
	if err := v.refuseUndoneAbove(p.read); err != nil {
		return err
	}
	if v.Undone == nil {
		return nil
	}
	old := slices.DeleteFunc(slices.Clone(v.Undone.Calls), func(id string) bool {
		return p.next[id] && !slices.ContainsFunc(p.calls, func(r Record) bool { return r.Request == id && !p.runsAgain(r) })
	})
	if len(old) == 0 {
		return nil
	}
	top, err := v.top(p.read)
	if err != nil {
		return err
	}
	why := Blocker{Text: "an undo of this run began, and may have given back " + v.undoneCalls(old) + ", which this reset would keep, or ask for under the old key"}
	return v.refuseUndone(top.Run, []Blocker{why}, p.anewAfterUndo())
}

// anewAfterUndo is the reset nearest to the one asked for that makes every call an undo gave
// back anew; nil when there is none.
func (p *planner) anewAfterUndo() *ResetRequest {
	names, known := p.view.undoneNames(p.view.Undone.Calls)
	if !known {
		return nil
	}
	again := ResetRequest{From: p.req.From, NextKey: union(p.req.NextKey, names), KeepDone: p.req.KeepDone, DropSignals: p.req.DropSignals}
	first := p.from
	for _, name := range names {
		key, _, _ := strings.Cut(name, "/")
		if r, ok := p.call(key); ok && r.Seq < first.Seq {
			first, again.From = r, r.Key
		}
	}
	asked := again
	asked.Inline = p.req.Inline
	if _, _, err := planReset(p.view, asked, p.read); err != nil {
		return nil
	}
	return &again
}

// undoneNames are the names that NextKey takes for the calls with these identities, in
// their order. known is false when one has none: it is of an ended generation, or another
// request has its place.
func (v View) undoneNames(identities []string) (names []string, known bool) {
	calls := v.callsByKey()
	known = true
	for _, id := range identities {
		name := ""
		if id == BodyKey(v.Instance) {
			name = FromBody
		}
		for key, r := range calls {
			if r.Request == id && r.Request != "" {
				name = key
			}
			if r.Kind != KindCall && r.Kind != KindSpawn {
				continue
			}
			links := v.childrenOf(r)
			switch {
			case !slices.ContainsFunc(links, func(l ChildLink) bool { return l.Identity == id }):
			case r.Kind == KindCall:
				name = key
			default:
				name = key + "/" + shortItem(links, id)
			}
		}
		if name == "" {
			known = false
			continue
		}
		names = append(names, name)
	}
	slices.Sort(names)
	return names, known
}

// undoneCalls are the calls with these identities in words.
func (v View) undoneCalls(identities []string) string {
	names, known := v.undoneNames(identities)
	if !known {
		names = append(names, "a call of an earlier attempt or generation")
	}
	return cmp.Or(joinSome(names, ", "), "what runs below it did")
}
