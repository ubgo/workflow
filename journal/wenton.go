package journal

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// This file holds what becomes of the word that a child told at its end, once the child goes
// on alone: a person reset or resumed it when no run above would take its end any more. It may
// charge or give back then, and the run above would believe the old word for ever.

// markWentOn marks st in the history of the runs above it: what they heard of it is old. It
// goes up through every run that has ended, since each told its own caller with that word in
// it, to the first that has not: that one tells at its end, which reads the mark.
func (st *RunState) markWentOn(tx Tx, now time.Time) error {
	for child := st; ; {
		up, err := callerOf(tx, child)
		if err != nil || up == nil {
			return err
		}
		up.run.noteWentOn(child.Run, up.at.Instance, now)
		switch up.run.Status {
		case RunDone, RunFailed, RunCancelled:
			child = up.run
		default:
			return nil
		}
	}
}

// noteWentOn marks every link of the run to the child: it may hang on several calls. Where the
// generation with that instance was pruned, its line says from now on that something may stand.
func (st *RunState) noteWentOn(child RunID, instance string, now time.Time) {
	isMarked := false
	mark := func(links []ChildLink) {
		for i := range links {
			if links[i].Run == child {
				links[i].WentOn, isMarked = true, true
			}
		}
	}
	mark(st.Children)
	for _, p := range st.Past {
		mark(p.Children)
	}
	for _, p := range st.Past {
		if l := p.Pruned; !isMarked && l != nil && l.Instance == instance && l.Children > 0 {
			l.Stood, l.NothingLeft, l.Doubt, l.SureIfDone = true, false, true, false
		}
	}
	st.note(now, fmt.Sprintf("run %s, below this one, was started again alone: what this run heard of it may not hold any more", child))
	if st.Err == nil || st.Status != RunFailed && st.Status != RunCancelled { // a cancelled one has the error of its last try
		return
	}
	err := *st.Err // another reader may hold the old one
	err.Code = AsPartial(err.Code)
	if !strings.Contains(err.Msg, wentOnBelow) {
		err.Msg += wentOnBelow
	}
	st.Err = &err
}

// wentOnBelow is added to the error of a run when a run below it goes on alone.
const wentOnBelow = "; a run below it was started again alone since: ask undo.Plan what stands before you pay or give back by hand"

// sinceWentOn is the stretch without the words of children that went on since: a call whose
// link is marked (ChildLink.WentOn) has told nothing. Of one that failed nobody knows then
// what it did, as of a Call whose Timeout passed. A call that is done stays done. Every reader of
// what stands comes here (View.stretches); View.Records keeps what the flow was given, which a
// replay needs.
func (s Stretch) sinceWentOn() Stretch {
	isCopy := false
	for _, l := range s.Children {
		if !l.WentOn {
			continue
		}
		i := slices.IndexFunc(s.Records, func(r Record) bool { return r.Key == l.Record })
		if i < 0 || s.Records[i].wentOn {
			continue
		}
		if !isCopy {
			s.Records, isCopy = slices.Clone(s.Records), true
		}
		s.Records[i] = s.Records[i].sinceWentOn()
	}
	return s
}

// sinceWentOn is the record of a call whose child went on.
func (r Record) sinceWentOn() Record {
	r.wentOn, r.NoEffect, r.NothingLeft, r.Untold, r.UntoldMore = true, false, false, nil, 0
	if r.Status == StatusFailed {
		r.Definite = false
		if r.Err != nil {
			err := *r.Err
			err.Code = AsPartial(err.Code)
			r.Err = &err
		}
	}
	return r
}

// asTold is the run with the words of its children as they told them, whether or not one went
// on since: for who asks the children too. hasMarked is called for each stretch with a child
// that did. The mark of a child that is a compensation stays, also when only one of the calls it
// hangs on gives something back: it may have taken its refund back, and who asks the children
// does not ask that.
func (v View) asTold(hasMarked func(Stretch)) View {
	marked := map[RunID]bool{}
	for c := range v.startedRuns() {
		if c.WentOn && !c.compensates {
			marked[c.Run] = true
		}
	}
	for _, s := range v.stretches() {
		for _, l := range s.Children {
			if marked[l.Run] && s.record(l.Record).Compensates != "" {
				delete(marked, l.Run)
			}
		}
	}
	if len(marked) == 0 {
		return v
	}
	unmark := func(s Stretch) []ChildLink {
		if !slices.ContainsFunc(s.Children, func(l ChildLink) bool { return marked[l.Run] }) {
			return s.Children
		}
		hasMarked(s)
		links := slices.Clone(s.Children)
		for i := range links {
			links[i].WentOn = links[i].WentOn && !marked[links[i].Run]
		}
		return links
	}
	v.Children = unmark(Stretch{Generation: v.Generation, Attempt: v.Attempt, Children: v.Children})
	v.Past = slices.Clone(v.Past)
	for i, s := range v.Past {
		v.Past[i].Children = unmark(s)
	}
	return v
}
