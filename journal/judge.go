package journal

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// This file asks what an operator must say before a child is made again (design
// 4.7, "The write that makes a new child judges the child it replaces"). The plan
// of a reset and the write that starts a child ask the same questions here, of
// the same facts; the write wins, since it comes last.

// childRun is a run a call had: the call as it was then.
type childRun struct {
	run  RunID
	call Record
	part Stretch
}

// runsFor are the runs that the calls of this run ever started under one child
// identity, the newest first.
func (v View) runsFor(identity string) []childRun {
	var out []childRun
	for _, s := range v.stretches() {
		for _, l := range slices.Backward(s.Children) {
			if l.Identity == identity && !slices.ContainsFunc(out, func(m childRun) bool { return m.run == l.Run }) {
				out = append(out, childRun{l.Run, s.record(l.Record), s})
			}
		}
	}
	return out
}

// childCalls are the calls of a stretch that have children, and those an earlier
// attempt of its generation made and it has not, whose next attempt may.
func (v View) childCalls(s Stretch) []Record {
	var out []Record
	for _, x := range v.stretches() {
		if x.Instance != s.Instance || x.Attempt > s.Attempt {
			continue
		}
		for _, r := range x.Records {
			if (r.Kind == KindCall || r.Kind == KindSpawn) && (x.Attempt == s.Attempt || !slices.ContainsFunc(s.Records, func(o Record) bool { return o.Key == r.Key }) &&
				!slices.ContainsFunc(out, func(o Record) bool { return o.Key == r.Key })) {
				out = append(out, r)
			}
		}
	}
	return out
}

// isAskedAbout reports whether an item of a Spawn is one to ask about: one the
// newest attempt with that call had, or, while it is still starting its items,
// the one before it. An item only an older list had is told of, and asked about
// when it comes back.
func (v View) isAskedAbout(r Record, identity string) bool {
	if r.Kind != KindSpawn {
		return true
	}
	for _, s := range v.stretches() {
		if s.Instance != v.Instance || !slices.ContainsFunc(s.Children, func(l ChildLink) bool { return l.Record == r.Key }) {
			continue
		}
		if slices.ContainsFunc(s.Children, func(l ChildLink) bool { return l.Record == r.Key && l.Identity == identity }) {
			return true
		}
		if s.Attempt != r.Attempt || r.Finished() {
			return false
		}
	}
	return false
}

// replace asks about every run a call had under an identity, for a new child in
// their place. A yes given for one holds while nothing of it changed.
func (w *childWalk) replace(parent View, identity, at string) error {
	for _, m := range parent.runsFor(identity) {
		above := parent.claimOn(m.call, m.part)
		if m.call.Compensates != "" { // what its last attempt did belongs to the effect it undid
			above = compensationClaim{made: true, inherited: true}
		}
		asks, waits, err := questionsAbout(w.read, m.run, at, w.call, above, !w.write)
		if err != nil {
			return err
		}
		w.p.waits = union(w.p.waits, waits)
		if yes := parent.Accepted[m.run]; yes != "" && len(asks) > 0 {
			if now, err := standsNow(w.read, m.run); err != nil {
				return err
			} else if now == yes {
				continue
			}
		}
		w.p.questions = append(w.p.questions, asks...)
	}
	return nil
}

// questionsAbout asks about a child that would become a new one while something
// it did stands or may and no compensation covers it: the new child would make
// that a second time under a key of its own. A Run does not count, since every
// attempt makes it again, nor what a later attempt reached. A run that was
// asked to stop is waited for. call is what NextKey names; stops says that the
// child is asked to stop before the call is made again.
func questionsAbout(read ReadRun, run RunID, at, call string, above compensationClaim, stops bool) (asks []question, waits []RunID, err error) {
	err = standingWalk{read, func(s Standing) error {
		where := fmt.Sprintf("child %s (%s)", s.Path, s.Run)
		q := question{kind: askLeft, next: call}
		switch {
		case s.Gone:
			q.what = where + " is gone, so nobody can say what it made"
		case s.Live && s.Stopping:
			waits = append(waits, s.Run)
			return nil
		case s.Live:
			q.kind, q.what = askLive, where
		case s.Word == UndoneDone, s.Reached, s.Record.Kind == KindRun:
			return nil
		case s.Pruned:
			q.what = fmt.Sprintf("%s did something in generation %d, which was pruned", where, s.Generation)
		case s.Body():
			q.what = fmt.Sprintf("the body of %s ran in attempt %d and saved no call", where, s.Attempt)
		default:
			q.what = fmt.Sprintf("%s made %s in attempt %d", where, callName(s.Generations, s.Generation, s.Record.Key), s.Attempt)
		}
		asks = append(asks, q)
		return nil
	}}.run(run, at, above, stops)
	return asks, waits, err
}

// standsNow is a digest of all that stands of a run and of those below it, ""
// while one of them may still act: nobody can say yes to what it does next.
func standsNow(read ReadRun, run RunID) (string, error) {
	h, live := sha256.New(), false
	err := Standings(read, run, func(s Standing) error {
		live = live || s.Live
		_, err := fmt.Fprintf(h, "%s %v %d %d %q %q %v %v %v %v\n", s.Run, s.Gone, s.Generation, s.Attempt, s.Record.Key, s.Record.Request, s.Done, s.GivenBack, s.Reached, s.Pruned)
		return err
	})
	if err != nil || live {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)[:16]), nil
}

// saveAcceptance saves an operator's yes to making again what stands of the runs
// that NextKey replaces.
func (st *RunState) saveAcceptance(read ReadRun, runs []RunID) error {
	for _, id := range runs {
		yes, err := standsNow(read, id)
		if err != nil {
			return err
		}
		if yes == "" {
			delete(st.Accepted, id)
			continue
		}
		if st.Accepted == nil {
			st.Accepted = map[RunID]string{}
		}
		st.Accepted[id] = yes
	}
	return nil
}

// noteRepeats notes what stands or may in the children that NextKey makes a new
// one of, and in the runs below them: the new child makes it a second time,
// under a key of its own.
func (p *ResetPlan) noteRepeats(v View, read ReadRun, identity, at string) error {
	for _, m := range v.runsFor(identity) {
		p.replaced = append(p.replaced, m.run)
		if yes := v.Accepted[m.run]; yes != "" {
			if now, err := standsNow(read, m.run); err != nil {
				return err
			} else if now == yes { // said before
				continue
			}
		}
		told := map[string]bool{}
		tell := standingWalk{read, func(s Standing) error {
			say := func(what string, a ...any) {
				p.Notes = append(p.Notes, fmt.Sprintf("child %s becomes a new one: %s", s.Path, fmt.Sprintf(what, a...)))
			}
			what := "what its body did"
			if !s.Body() {
				what = callName(s.Generations, s.Generation, s.Record.Key)
			}
			switch id := string(s.Run) + "/" + cmp.Or(s.Record.Request, what); {
			case s.Gone:
				say("its run %s is gone, so what it made may be made again under a new key", s.Run)
			case s.Live:
				if !s.Stopping {
					p.stop = append(p.stop, s.Run)
				}
				say("its run %s may still act and is asked to stop. Your yes does not cover what it does until then: the call waits for it, and asks again if more stands", s.Run)
			case s.Pruned:
				say("its generation %d was pruned, and what it did is made again under a new key", s.Generation)
			case s.Word == UndoneDone || told[id]:
			default:
				told[id] = true
				if s.Done {
					say("%s of it is done, and is made again under a new key", what)
				} else {
					say("nobody knows whether %s of it happened, and it is made again under a new key", what)
				}
			}
			return nil
		}}
		if err := tell.run(m.run, at, v.claimOn(m.call, m.part), true); err != nil {
			return err
		}
	}
	return nil
}

// leftChild is a child that a call made with another input leaves as it is, and
// what of it stands or may.
type leftChild struct {
	run  RunID
	item string // of a Spawn: its short name, as NextKey takes it
	left string
}

// leftBehind are the children that a call made again leaves as they are.
type leftBehind struct {
	attempt int         // the newest that made the call; 0: none did
	kids    []leftChild // the first few of which something stands or may, or that may still act
	more    bool        // there are more of those
}

// childrenLeftBehind are the children the call had in the newest attempt that
// made it, those that goes holds for.
// Another input is another request, so nobody is asked (owner, 2026-12-26).
func (v View) childrenLeftBehind(read ReadRun, call string, goes func(ChildLink) bool) (leftBehind, error) {
	for _, s := range v.stretches() {
		if s.Instance != v.Instance || !slices.ContainsFunc(s.Children, func(l ChildLink) bool { return l.Record == call }) {
			continue
		}
		out := leftBehind{attempt: s.Attempt}
		r := s.record(call)
		for _, l := range s.Children {
			if l.Record != call || !goes(l) {
				continue
			}
			left, err := whatStands(read, l, v.claimOn(r, s))
			if err != nil {
				return leftBehind{}, err
			}
			if left == "" {
				continue
			}
			if len(out.kids) == 3 {
				out.more = true
				return out, nil
			}
			c := leftChild{run: l.Run, left: left}
			if r.Kind == KindSpawn {
				c.item = shortItem(v.atStretch(s).childrenOf(r), l.Identity)
			}
			out.kids = append(out.kids, c)
		}
		return out, nil
	}
	return leftBehind{}, nil
}

// items names the items of an older list and what stands of each.
func (b leftBehind) items() string {
	var out []string
	for _, c := range b.kids {
		out = append(out, fmt.Sprintf("%s (child %s): %s", c.item, c.run, c.left))
	}
	if b.more {
		out = append(out, "and more")
	}
	return strings.Join(out, "; ")
}

// whatStands names the first few things that stand of a child and of those below
// it. A run that may still act comes first: what it does next is told nowhere
// else.
func whatStands(read ReadRun, l ChildLink, above compensationClaim) (string, error) {
	var live, out []string
	err := standingWalk{read, func(s Standing) error {
		who := cmp.Or(s.Path, "it")
		switch {
		case s.Gone:
			out = append(out, who+" is gone, so nobody can say what it made")
			return nil
		case s.Live && s.Stopping:
			live = append(live, who+" was asked to stop, and may act until it has")
			return nil
		case s.Live:
			live = append(live, fmt.Sprintf("%s has not ended, and may still act (run %s)", who, s.Run))
			return nil
		case s.Word == UndoneDone, s.Reached:
			return nil
		}
		name := callName(s.Generations, s.Generation, s.Record.Key)
		if s.Path != "" {
			name = s.Path + "/" + name
		}
		switch {
		case s.Pruned:
			name = fmt.Sprintf("generation %d, which was pruned,", s.Generation)
		case s.Body():
			name = "the work of its body"
		}
		how := " stands"
		if !s.Done {
			how = " may stand"
		}
		out = append(out, name+how)
		return nil
	}}.run(l.Run, "", above, !l.Detached)
	out = append(live, out...)
	if n := len(out) - 3; n > 0 {
		out = append(out[:3], fmt.Sprintf("%d more", n))
	}
	return strings.Join(out, ", "), err
}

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
	ask := func(name string) (*ResetPlan, error) {
		p := &ResetPlan{req: ResetRequest{DropSignals: c.req.DropSignals}}
		w := childWalk{p: p, read: read, call: name, keepDone: c.req.KeepDone, write: true}
		if c.st == nil {
			return p, w.replace(c.parent.view(), id, name)
		}
		return p, w.visit(View{Declines: c.parent.Declines}, ChildLink{Run: c.st.Run, Record: c.at.Key, Identity: id}, name)
	}
	p, err := ask(c.at.Key)
	if err != nil {
		return false, err
	}
	for _, run := range p.waits {
		st, err := find(c.tx, run)
		if err != nil {
			return false, err
		}
		if !slices.Contains(st.AskedBy, c.parent.Run) {
			st.AskedBy = append(st.AskedBy, c.parent.Run)
		}
		if c.req.Inline && st.Status == RunRunning { // such a pass ends with its process: its worker is dead, and no other ends the run
			if err := endCancelled(c.tx, st, c.req.Now); err != nil {
				return false, err
			}
		}
	}
	if len(p.waits) > 0 {
		c.b.Stopping = true
		return true, nil
	}
	if len(p.questions) == 0 {
		return false, nil
	}
	v := c.parent.view()
	if c.req.Parent.Size > 0 {
		call := v.stretchOf(v.Generation, v.Attempt).record(c.at.Key)
		if p, err = ask(c.at.Key + "/" + shortItem(v.childrenOf(call), id)); err != nil {
			return false, err
		}
	}
	all, err := PlanReset(v, ResetRequest{From: c.at.Key, KeepDone: c.parent.KeepDone, DropSignals: c.parent.DropSignals}, read)
	if f := (*ForwardError)(nil); errors.As(err, &f) { // no name answers it
		f.is = ErrUnsettled
		return false, f
	}
	if err != nil && !errors.Is(err, ErrMisuse) {
		return false, err
	}
	for _, q := range p.questions {
		if !slices.Contains(all.questions, q) {
			all.questions = append(all.questions, q)
		}
	}
	return false, fmt.Errorf("%w: %s", ErrUnsettled, all.answerRequest(c.parent.Run))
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
	p, err := PlanReset(v, req, readerOf(tx))
	switch {
	case len(p.questions) > 0: // its other calls have questions of their own
		return "; or, for the parent: " + p.answerRequest(st.Run), nil
	case errors.Is(err, ErrMisuse):
		return "", nil
	case err != nil:
		return "", err
	}
	return fmt.Sprintf("; or reset run %s from %s with %s, which makes a new child that does everything in this one again under new keys", st.Run, p.From, p.requestOptions(nil)), nil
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
	c.st.note(now, fmt.Sprintf("made with another input than in attempt %d of run %s, whose child %s stays as it is: %s", left.attempt, c.parent.Run, old.run, old.left))
	c.parent.note(now, fmt.Sprintf("%s was made with another input than in attempt %d, whose child %s stays as it is: %s", c.at.Key, left.attempt, old.run, old.left))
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
	c.parent.note(now, fmt.Sprintf("%s was made with another list than in attempt %d, and what only that one had stays as it is: %s", c.at.Key, left.attempt, left.items()))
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
