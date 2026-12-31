package journal

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// This file asks what an operator must say before a child is made again (design
// 4.7, "The write that makes a new child judges the child it replaces"). The plan
// of a reset and the write that starts a child ask the same questions here, of
// the same facts; the write wins, since it comes last.

// question is one thing a reset cannot decide about its children for an
// operator.
type question struct {
	kind questionKind
	what string
	next string // what NextKey names for it
}

type questionKind int

const (
	askLeft questionKind = iota // something stands or may, and no compensation covers it
	askLive                     // a run below may still act
)

// requestOptions are the options of a whole request, in words: next, with those
// the request gave already, since an answer is not kept from one refused reset to
// the next.
func (p *ResetPlan) requestOptions(next []string) string {
	var out []string
	if next = union(p.req.NextKey, next); len(next) > 0 {
		out = append(out, "NextKey("+quoteNames(next)+")")
	}
	if p.req.KeepDone {
		out = append(out, "KeepDone")
	}
	if p.req.DropSignals {
		out = append(out, "DropSignals")
	}
	return strings.Join(out, " and ")
}

// refuseOpenQuestions is the reset's error for the questions about its children,
// nil when there is none.
func (p *ResetPlan) refuseOpenQuestions() error {
	if len(p.questions) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrMisuse, p.answerRequest(""))
}

// answerRequest is all the questions in words, and the one request that answers
// them: followed one by one, each answer would drop the one before. run is the
// run to reset, "" for the one the reader is resetting.
func (p *ResetPlan) answerRequest(run RunID) string {
	what := map[questionKind][]string{}
	var next []string
	for _, q := range p.questions {
		what[q.kind] = union(what[q.kind], []string{q.what})
		next = union(next, []string{q.next})
	}
	say := func(k questionKind) string { return strings.Join(what[k], ", and ") }
	var out []string
	if len(what[askLeft]) > 0 {
		out = append(out, say(askLeft)+", which stands or may, and nothing says it was given back: no later attempt reached it, and a new child would make it again under a new key: check the provider")
	}
	if len(what[askLive]) > 0 {
		out = append(out, say(askLive)+" may still act, and what it does then no compensation gave back: cancel it or wait until it ends")
	}
	which := ""
	if run != "" {
		which = "run " + string(run) + " "
	}
	on := fmt.Sprintf("reset %sfrom %s with %s", which, p.From, p.requestOptions(next))
	const does = ", which makes a new child that does everything again"
	switch {
	case len(what[askLeft]) > 0:
		on = ", and once it is given back or accepted, " + on + does
	default:
		on = ", or " + on + ", which asks it to stop and makes a new child that does everything again"
	}
	return strings.Join(out, "; and ") + on
}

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

// childWalk reads one child of the run, and the children under it.
type childWalk struct {
	p        *ResetPlan
	read     ReadRun
	call     string // what NextKey names to make it a new child
	keepDone bool
	write    bool // it is asked by the write that starts the child, not by a plan
}

// child looks at child l of a call r that parent made: at what a new one would
// replace, when the call would not start this very run again, else into it. at is
// the path of the parent, and raised that its identity gets a new key.
func (w *childWalk) child(parent View, r Record, links []ChildLink, l ChildLink, at string, raised bool) error {
	at += r.Key
	if r.Kind == KindSpawn {
		at += "/" + shortItem(links, l.Identity)
	}
	if !raised {
		c, err := w.read(l.Run)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if err != nil || c.isStartOf(parent, l) {
			return w.visit(parent, l, at)
		}
	}
	return w.replace(parent, l.Identity, at)
}

// isStartOf reports whether the call that parent's child l was made for would
// start this very run again: the count of the call's identity says under which
// key it asks, and a child under an older one never starts again.
func (v View) isStartOf(parent View, l ChildLink) bool {
	return v.Key == "" || v.Key == WithDecline(l.Identity, parent.Declines[l.Identity])
}

// visit looks at one run: at is its path from the run being reset.
func (w *childWalk) visit(parent View, l ChildLink, at string) error {
	v, err := w.read(l.Run)
	if errors.Is(err, ErrNotFound) {
		w.p.Notes = append(w.p.Notes, fmt.Sprintf("child %s (%s) was pruned: the call will fail; NextKey(%q) makes a new one", at, l.Run, w.call))
		return nil
	}
	if err != nil || w.keepDone && v.Status == RunDone { // kept: nothing of it runs again
		return err
	}
	if i := slices.IndexFunc(v.Past, func(s Stretch) bool { return s.Continued && s.Pruned != nil && s.Pruned.Took }); i >= 0 && !w.p.req.DropSignals {
		w.p.Notes = slices.Insert(w.p.Notes, 0, fmt.Sprintf("child %s: generation %d (%s) was pruned: the signals it took cannot be offered again; the call will fail, or reset with DropSignals", at, v.Past[i].Generation, l.Run))
		return nil // so nothing of it runs again
	}
	w.p.noteEffectsWithoutKey(v, at)
	for _, g := range v.generations() {
		in := v.atStretch(g)
		for _, r := range v.childCalls(g) {
			links := in.childrenOf(r)
			for _, l := range links {
				before, waits := len(w.p.questions), len(w.p.waits)
				if err := w.child(in, r, links, l, at+"/"+callName(v.Generation, g.Generation, ""), false); err != nil {
					return err
				}
				if !in.isAskedAbout(r, l.Identity) {
					w.p.questions, w.p.waits = w.p.questions[:before], w.p.waits[:waits]
				}
			}
		}
	}
	return nil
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

// union is a, then what of b it lacks.
func union[T comparable](a, b []T) []T {
	out := slices.Clone(a)
	for _, x := range b {
		if !slices.Contains(out, x) {
			out = append(out, x)
		}
	}
	return out
}

// quoteNames writes names as an operator writes them.
func quoteNames(names []string) string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = strconv.Quote(n)
	}
	return strings.Join(out, ", ")
}
