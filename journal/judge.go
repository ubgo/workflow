package journal

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

// judge asks about the child in the write that starts it. When a run must stop
// first the parent waits for it (Begun.Stopping, and true); when an operator must
// say something nothing starts, and the parent stops as changed.
func (c *childStart) judge() (wait bool, err error) {
	id := c.req.Parent.Identity
	if c.st == nil && c.parent.Declines[id] == 0 { // it replaces nothing
		return false, nil
	}
	if err := c.checkForwardOnly(); err != nil {
		return false, err
	}
	read := readerOf(c.tx)
	ask := func(name string) (questions, error) {
		w := childWalk{read: read, call: name, keepDone: c.req.KeepDone, dropSignals: c.req.DropSignals, write: true}
		if c.st == nil {
			return w.replace(c.parent.view(), id, name)
		}
		return w.visit(c.st.Run, name)
	}
	found, err := ask(c.at.Key)
	if err != nil {
		return false, err
	}
	for _, run := range found.waits {
		if err := c.waitFor(run); err != nil {
			return false, err
		}
	}
	if len(found.waits) > 0 {
		c.b.Stopping = true
		return true, nil
	}
	if len(found.asks) == 0 {
		return false, nil
	}
	v := c.parent.view()
	if c.req.Parent.Size > 0 {
		call := v.stretchOf(v.Generation, v.Attempt).record(c.at.Key)
		if found, err = ask(c.at.Key + "/" + shortItem(v.childrenOf(call), id)); err != nil {
			return false, err
		}
	}
	return false, v.refuseStart(read, ResetRequest{From: c.at.Key, KeepDone: c.parent.KeepDone, DropSignals: c.parent.DropSignals}, found.asks)
}

// waitFor makes the parent wait for the end of a run that was asked to stop.
func (c *childStart) waitFor(run RunID) error {
	st, err := find(c.tx, run)
	if err != nil {
		return err
	}
	if !slices.Contains(st.AskedBy, c.parent.Run) {
		st.AskedBy = append(st.AskedBy, c.parent.Run)
	}
	if c.req.Inline && st.Status == RunRunning { // such a pass ends with its process: its worker is dead, and no other ends the run
		return endCancelled(c.tx, st, c.req.Now)
	}
	return nil
}

// refuseStart is the error of a start that must not be made before an operator
// answered asks. It names the one reset of the run that answers them, with what
// that reset asks of the run's other children.
func (v View) refuseStart(read ReadRun, reset ResetRequest, asks []question) error {
	_, err := PlanReset(v, reset, read)
	var forward *ForwardError
	var open *openQuestions
	switch {
	case errors.As(err, &forward): // no name answers it
		forward.is = ErrUnsettled
		return forward
	case errors.As(err, &open):
		asks = union(open.asks, asks)
	case err != nil && !errors.Is(err, ErrMisuse):
		return err
	}
	return fmt.Errorf("%w: %s", ErrUnsettled, reset.answerRequest(asks, v.Run))
}

// replacementAdvice is the request that makes a new child in place of one the
// run waits on: whatever that child asks, its parent can have everything in it
// made again.
func (st *RunState) replacementAdvice(tx Tx, child RunID) (string, error) {
	v := st.view()
	i := slices.IndexFunc(v.Children, func(l ChildLink) bool { return l.Run == child })
	if i < 0 {
		return "", nil
	}
	l := v.Children[i]
	call := v.stretches()[0].record(l.Record)
	name := l.Record
	if call.Kind == KindSpawn {
		name += "/" + shortItem(v.childrenOf(call), l.Identity)
	}
	req := ResetRequest{From: l.Record, NextKey: []string{name}, KeepDone: st.KeepDone, DropSignals: st.DropSignals}
	_, err := PlanReset(v, req, readerOf(tx))
	var open *openQuestions
	switch {
	case errors.As(err, &open): // its other calls have questions of their own
		return "; or, for the parent: " + req.answerRequest(open.asks, st.Run), nil
	case errors.Is(err, ErrMisuse):
		return "", nil
	case err != nil:
		return "", err
	}
	return fmt.Sprintf("; or reset run %s from %s with %s, which makes a new child that does everything in this one again under new keys",
		st.Run, req.From, req.requestOptions(nil)), nil
}

// noteOtherInput writes on both pages that the call was made with another input
// than before, when something of the child it had then stands or may.
func (c *childStart) noteOtherInput(now time.Time) error {
	if c.req.Parent.Size > 0 || !c.hasEarlierAttempt() {
		return nil
	}
	v := c.parent.view()
	v.Children = nil // but for this start
	left, err := v.childrenLeftBehind(readerOf(c.tx), c.at.Key, func(l ChildLink) bool { return l.Identity != c.req.Parent.Identity })
	if err != nil || len(left.kids) == 0 {
		return err
	}
	old := left.kids[0]
	c.st.note(now, fmt.Sprintf("made with another input than in attempt %d of run %s, whose child %s stays as it is: %s",
		left.attempt, c.parent.Run, old.run, old.left))
	c.parent.note(now, fmt.Sprintf("%s was made with another input than in attempt %d, whose child %s stays as it is: %s",
		c.at.Key, left.attempt, old.run, old.left))
	return nil
}

// noteDroppedItems writes on the parent's page, with the start that completes a
// Spawn's list, in whatever order its items start, what stands of the items
// that only the list of the attempt before had.
func (c *childStart) noteDroppedItems(now time.Time) error {
	if c.req.Parent.Size == 0 || c.b.Stopping || !c.hasEarlierAttempt() {
		return nil
	}
	list := c.parent.Children // the view is built once, for a whole list: it holds every child
	listed := 0
	for _, l := range list {
		if l.Record == c.at.Key {
			listed++
		}
	}
	if g := c.parent.Groups[c.at.Key]; g == nil || listed+g.Unmade < c.req.Parent.Size {
		return nil // an item that waits for its old run to stop is not there yet
	}
	v := c.parent.view()
	v.Children = nil
	left, err := v.childrenLeftBehind(readerOf(c.tx), c.at.Key, func(l ChildLink) bool {
		return !slices.ContainsFunc(list, func(n ChildLink) bool { return n.Record == c.at.Key && n.Identity == l.Identity })
	})
	if err != nil || len(left.kids) == 0 {
		return err
	}
	c.parent.note(now, fmt.Sprintf("%s was made with another list than in attempt %d, and what only that one had stays as it is: %s",
		c.at.Key, left.attempt, left.items()))
	return nil
}

// hasEarlierAttempt reports whether the generation that makes the call had an
// attempt before this one.
func (c *childStart) hasEarlierAttempt() bool {
	return slices.ContainsFunc(c.parent.Past, func(p *PastState) bool { return p.Instance == c.at.Instance })
}

// readerOf reads runs in a write.
func readerOf(tx Tx) ReadRun {
	return func(id RunID) (View, error) {
		st, err := find(tx, id)
		if err != nil {
			return View{}, err
		}
		return st.view(), nil
	}
}
