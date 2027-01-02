package journal

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// UndoMark says that an undo of the run began, so that what was given back is not built on
// again. Package undo writes it before it gives anything back (BeginRequest.Undone). It
// belongs to one attempt: the next one has none.
type UndoMark struct {
	// Whole: the undo was asked for this run, with every run below it.
	Whole bool `json:"whole,omitempty"`
	// Calls are the calls that it gives back, or that lead to a run where it gives
	// something back.
	Calls []UndoneCall `json:"calls,omitempty"`
	// At is when the newest undo marked the run, by the store's clock: a prune lets the run be
	// for as long after it as after its end (RunState.AgesFrom). The store sets it; zero in a
	// mark that was saved before it had one.
	At time.Time `json:"at,omitzero"`
}

// UndoneCall is one call in an UndoMark. NextKey puts a new call, or a new child, in the place
// of an old one, and both have one identity. Only the key tells which of the two was undone.
type UndoneCall struct {
	Identity string `json:"identity"` // Record.Request or ChildLink.Identity
	// Key is the key that it was sent under (Stretch.SentKey), or that its child has (View.Key).
	// "" when nobody noted it: then each call with the identity counts as undone.
	Key string `json:"key,omitempty"`
}

// UnmarshalJSON also reads a plain string, the identity alone, as marks were saved before they
// had a key.
func (c *UndoneCall) UnmarshalJSON(b []byte) error {
	var identity string
	if json.Unmarshal(b, &identity) == nil {
		*c = UndoneCall{Identity: identity}
		return nil
	}
	type plain UndoneCall
	return json.Unmarshal(b, (*plain)(c))
}

// isOf reports whether it is the call with that identity that was sent under key, or may be.
func (c UndoneCall) isOf(identity, key string) bool {
	return c.Identity == identity && (c.Key == "" || key == "" || c.Key == key)
}

// held are the calls of the mark that the attempt with these counts (View.Declines) stands on,
// or would ask for once more under the same key. The others were replaced since: a provider
// gets another key for what stands in their place, and giving them back took nothing from it.
func (m *UndoMark) held(declines map[string]int) []UndoneCall {
	if m == nil {
		return nil
	}
	var out []UndoneCall
	for _, c := range m.Calls {
		if c.isOf(c.Identity, WithDecline(c.Identity, declines[c.Identity])) {
			out = append(out, c)
		}
	}
	return out
}

// UndoHolds reports whether an undo holds the current attempt, so that a resume of it is
// refused, and which of its calls that undo gives back. An undo of a call or a child that
// NextKey had replaced before holds nothing: the attempt does not build on that one.
func (v View) UndoHolds() (calls []UndoneCall, holds bool) {
	calls = v.Undone.held(v.Declines)
	return calls, v.Undone != nil && (v.Undone.Whole || len(calls) > 0)
}

// UndoBegan reports whether an undo of the run began, in whichever attempt. What came of it
// undo.Plan says.
func (v View) UndoBegan() bool {
	return v.Undone != nil || slices.ContainsFunc(v.Attempts, func(a AttemptEnd) bool { return a.Undone != nil })
}

// undoBegan reports whether an undo that was to give back the call with this identity, sent
// under key in this attempt, began: in the attempt itself or in a later one.
func (v View) undoBegan(identity, key string, attempt int) bool {
	names := func(m *UndoMark) bool {
		return m != nil && slices.ContainsFunc(m.Calls, func(c UndoneCall) bool { return c.isOf(identity, key) })
	}
	return identity != "" && (names(v.Undone) || slices.ContainsFunc(v.Attempts, func(a AttemptEnd) bool { return a.N >= attempt && names(a.Undone) }))
}

// undoBeganFor is undoBegan for call r of stretch s. A Spawn has no identity: its items have.
func (v View) undoBeganFor(r Record, s Stretch) bool {
	if r.Kind != KindSpawn {
		return v.undoBegan(r.Request, s.SentKey(r), s.Attempt)
	}
	return slices.ContainsFunc(s.Children, func(l ChildLink) bool { return l.Record == r.Key && v.UndoBeganIn(l, s) })
}

// UndoBeganIn reports whether an undo that was to give back something of this child, or of a run
// below it, began: link l of stretch s. An undo of a child that NextKey replaced is not one of
// the child that took its place.
func (v View) UndoBeganIn(l ChildLink, s Stretch) bool {
	return v.undoBegan(l.Identity, WithDecline(l.Identity, s.Declines[l.Identity]), s.Attempt)
}

// UndoBeganOver reports whether an undo that was to give back something of this generation
// began, of which a prune left only a line. An undo marks the calls that it can read, and each
// identity begins with the instance of its generation: so one that began after the prune does
// not count, since it gave nothing of it back. A mark with the key of a call alone, which has no
// instance, may be of any generation, so it counts.
func (v View) UndoBeganOver(line Stretch) bool {
	instance := instanceOf(line.Instance, line.Pruned)
	names := func(m *UndoMark) bool {
		return m != nil && (instance == "" || slices.ContainsFunc(m.Calls, func(c UndoneCall) bool {
			return strings.HasPrefix(c.Identity, instance+"/") || !strings.Contains(c.Identity, "/")
		}))
	}
	return names(v.Undone) || slices.ContainsFunc(v.Attempts, func(a AttemptEnd) bool { return a.N >= line.Attempt && names(a.Undone) })
}

// clone is a copy that shares nothing with m.
func (m *UndoMark) clone() *UndoMark {
	if m == nil {
		return nil
	}
	return &UndoMark{Whole: m.Whole, Calls: slices.Clone(m.Calls), At: m.At}
}

// markUndone adds the mark of one more undo to the run, which no pass may hold: what is
// under way could still build on what is given back. A mark is never taken out here, since
// two undos may be at work at once. now is the time of the write.
func (st *RunState) markUndone(more *UndoMark, now time.Time) error {
	if !st.Status.Stopped() {
		return fmt.Errorf("%w: run %s is %s: only a run that stopped is marked as undone", ErrLeaseLost, st.Run, st.Status)
	}
	if st.Undone == nil {
		st.Undone = &UndoMark{}
	}
	st.Undone.Whole = st.Undone.Whole || more.Whole
	st.Undone.Calls = union(st.Undone.Calls, more.Calls)
	if now.After(st.Undone.At) {
		st.Undone.At = now
	}
	return nil
}

// AgesFrom is the time from which a prune counts the age of a run that ended: its end, or when
// an undo last began on it, whichever is later. An undo that failed halfway needs the run to
// give back the rest. Zero: the run has not ended.
func (st *RunState) AgesFrom() time.Time {
	if st.Undone != nil && !st.Ended.IsZero() && st.Undone.At.After(st.Ended) {
		return st.Undone.At
	}
	return st.Ended
}

// forgetUndoneAbove takes the call that leads to st, which was started anew alone, out of
// the marks of the runs above. It stops at the first run that an undo still holds: another one
// gave something back below it. It stops too where st is a child that NextKey replaced, since
// the runs above do not build on that one. A marked run is at no work, so no lease is broken by
// this.
func (st *RunState) forgetUndoneAbove(tx Tx) error {
	for child := st; ; {
		up, err := callerOf(tx, child)
		if err != nil || up == nil || up.run.Undone == nil {
			return err
		}
		mark, identity := up.run.Undone, child.Parent.Identity
		isNow := child.Key == "" || child.Key == WithDecline(identity, up.run.Declines[identity])
		mark.Calls = slices.DeleteFunc(mark.Calls, func(c UndoneCall) bool { return c.isOf(identity, child.Key) && (c.Key != "" || isNow) })
		if !mark.Whole && len(mark.Calls) == 0 {
			up.run.Undone = nil
		}
		if !isNow || mark.Whole || len(mark.held(up.run.Declines)) > 0 {
			return nil
		}
		child = up.run
	}
}

// freedBy are the calls above st whose runs go on when st stops them no longer, the nearest
// first, and the one after them, which st did not stop. Each of those runs is asked what a
// resume of it is asked (checkResume), the highest first. held is the first refusal: then
// none of them goes on.
func (st *RunState) freedBy(tx Tx) (ups []*caller, held, err error) {
	var freed []*RunState
	for child := st; ; child = freed[len(freed)-1] {
		up, err := callerOf(tx, child)
		if err != nil {
			return nil, nil, err
		}
		if up != nil {
			ups = append(ups, up)
		}
		if up == nil || !up.isStoppedBy(child.Run) {
			break
		}
		freed = append(freed, up.run)
	}
	for _, run := range slices.Backward(freed) {
		err := run.checkResume(readerOf(tx))
		if errors.Is(err, ErrMisuse) {
			return ups, err, nil
		}
		if err != nil {
			return nil, nil, err
		}
	}
	return ups, nil, nil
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
		freed = freed && up.Status == RunChanged && up.changedBy == child.Run
		if m := up.Undone; m != nil {
			others := slices.DeleteFunc(m.held(up.Declines), func(c UndoneCall) bool { return c.isOf(child.Parent.Identity, child.Key) })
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
	return v.refuseUndone(top.Run, why)
}

// refuseUndone is the refusal for the undos in why, nil when there is none. The effects are
// not listed: the journal knows that an undo began, and not what it came to. ways are those
// beside the new run.
func (v View) refuseUndone(top RunID, why []Blocker, ways ...Way) error {
	if len(why) == 0 {
		return nil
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
	calls, holds := v.UndoHolds()
	if !holds {
		return v.refuseUndoneAbove(read)
	}
	if len(calls) == 0 { // of the whole run, and what stands in it now was left to a person
		calls = v.Undone.Calls
	}
	top, err := v.top(read)
	if err != nil {
		return err
	}
	why := Blocker{
		Text: fmt.Sprintf("an undo of run %s began, and may have given back %s, which a resume would build on", v.Run, v.undoneCalls(calls)),
		Runs: []RunID{v.Run},
	}
	return v.refuseUndone(top.Run, []Blocker{why})
}

// checkUndone refuses a reset that would build on what an undo gave back: a marked call
// that stays, or that goes out again under the key it had, which a provider answers with
// what was given back since. NextKey makes it anew.
func (p *planner) checkUndone() error {
	v := p.view
	if err := v.refuseUndoneAbove(p.read); err != nil {
		return err
	}
	held := v.Undone.held(v.Declines)
	old := slices.DeleteFunc(slices.Clone(held), func(c UndoneCall) bool {
		return p.next[c.Identity] && !slices.ContainsFunc(p.calls, func(r Record) bool { return r.Request == c.Identity && !p.runsAgain(r) })
	})
	if len(old) == 0 {
		return nil
	}
	top, err := v.top(p.read)
	if err != nil {
		return err
	}
	why := Blocker{Text: "an undo of this run began, and may have given back " + v.undoneCalls(old) + ", which this reset would keep, or ask for under the old key"}
	ways, err := p.wayAfterUndo(held)
	if err != nil {
		return err
	}
	return v.refuseUndone(top.Run, []Blocker{why}, ways...)
}

// wayAfterUndo is the way of anewAfterUndo, none when the run above took this run's end.
func (p *planner) wayAfterUndo(held []UndoneCall) ([]Way, error) {
	taken, unless, err := p.view.endTaken(p.read)
	if err != nil || taken {
		return nil, err
	}
	again := p.anewAfterUndo(held)
	if again == nil {
		return nil, nil
	}
	w := newResetWay(*again, "makes what was given back anew, under new keys").unlessTaken(unless)
	w.Text += ": see first that the undo ended, or it stands twice"
	return []Way{w}, nil
}

// anewAfterUndo is the reset nearest to the one asked for that makes every call an undo gave
// back anew; nil when there is none. held are those calls.
func (p *planner) anewAfterUndo(held []UndoneCall) *ResetRequest {
	names, known := p.view.undoneNames(held)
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

// undoneNames are the names that NextKey takes for these calls, sorted. known is false when one
// has none: it is of an ended generation, or another request has its place.
func (v View) undoneNames(undone []UndoneCall) (names []string, known bool) {
	calls := v.callsByKey()
	now := map[string]bool{}
	for _, r := range v.calls() {
		now[r.Key] = true
	}
	// One request may have stood at two places. The one in the current attempt is where a reset
	// makes it again, so it goes first, and the order of a map never decides.
	places := slices.SortedFunc(maps.Keys(calls), func(a, b string) int {
		if now[a] != now[b] {
			if now[a] {
				return -1
			}
			return 1
		}
		return cmp.Compare(a, b)
	})
	known = true
	for _, c := range undone {
		name := ""
		if c.Identity == BodyKey(v.Instance) {
			name = FromBody
		}
		for _, key := range places {
			if name != "" {
				break
			}
			name = v.nameAt(key, calls[key], c.Identity)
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

// nameAt is the name of the request or child id when call r at place key made it, else "".
func (v View) nameAt(key string, r Record, id string) string {
	if r.Kind == KindCall || r.Kind == KindSpawn {
		links := v.childrenOf(r)
		switch {
		case !slices.ContainsFunc(links, func(l ChildLink) bool { return l.Identity == id }):
		case r.Kind == KindCall:
			return key
		default:
			return key + "/" + shortItem(links, id)
		}
	}
	if r.Request == id && r.Request != "" {
		return key
	}
	return ""
}

// undoneCalls are these calls in words.
func (v View) undoneCalls(undone []UndoneCall) string {
	names, known := v.undoneNames(undone)
	if !known {
		names = append(names, "a call of an earlier attempt or generation")
	}
	return cmp.Or(joinSome(names, ", "), "what runs below it did")
}
